import os
import io
import boto3
import pandas as pd

from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.telegram.hooks.telegram import TelegramHook
from airflow.operators.empty import EmptyOperator


S3_BUCKET = "italy-dwh-bucket"
# Получаем абсолютный путь к текущей папке с DAG
DAG_FOLDER = os.path.dirname(os.path.abspath(__file__))

# Функция отправки уведомления в Telegram при сбое
def send_telegram_failure_notification(context):
    dag_id = context.get('task_instance').dag_id
    task_id = context.get('task_instance').task_id
    execution_date = context.get('execution_date')
    exception = context.get('exception')
    log_url = context.get('task_instance').log_url

    message = (
        f"❌ **🚨 Airflow DAG Alert** ❌\n\n"
        f"**DAG:** `{dag_id}`\n"
        f"**Task:** `{task_id}`\n"
        f"**Date:** {execution_date.strftime('%Y-%m-%d %H:%M:%S')}\n"
        f"**Error:** `{exception}`\n\n"
        f"🔗 [Смотреть логи]({log_url})"
    )

    # Имя подключения из Airflow Connections (создайте его заранее)
    telegram_hook = TelegramHook(telegram_conn_id='telegram_default')
    telegram_hook.send_message(api_params={'text': message, 'parse_mode': 'Markdown'})

def clearance(df: pd.DataFrame) -> pd.DataFrame:
    # TODO Реализовать принятые функции очистки данных из italy.ipunb
    df = df.drop_duplicates()
    return df

def transform(df: pd.DataFrame) -> pd.DataFrame:
    # TODO Реализовать функции трансформации данных из italy.ipunb

    # сохранение только последней редакции чека по времени закрытия
    def keep_latest_conta(df: pd.DataFrame) -> pd.DataFrame:
        # 1. Приводим время к формату datetime для точного сравнения
        df["Время закрытия"] = pd.to_datetime(
            df["Время закрытия"], format="%d.%m.%Y %H:%M"
        )

        # 2. Находим максимальное (самое позднее) время закрытия для каждого чека
        latest_times = df.groupby("Номер чека")["Время закрытия"].transform("max")

        # 3. Оставляем только те строки, где время совпадает с максимальным для этого чека
        df_cleaned = df[df["Время закрытия"] == latest_times]

        return df_cleaned

    df = keep_latest_conta(df)
    return df


def validate(df: pd.DataFrame):
    """
    Вызывает исключение (например, ValueError), если данные невалидны.
    Если данные корректны — ничего не возвращает.
    """
    if df.empty:
        raise ValueError("Таблица raw_fact пуста! Валидация не пройдена.")

    # Пример проверки: receipt_number не должен содержать NULL
    if df['receipt_number'].isnull().any():
        raise ValueError("Обнаружены пустые значения в receipt_number!")

    # TODO Добавить другие проверки качества данных, например:
    # TODO Поиск точного количества пропусков в каждой колонке
    # TODO Проверка на отрицательные значения полей с количествами
    # TODO Проверка на единое время закрытия для всех позиций одного чека

# Настройки по умолчанию для всех задач
default_args = {
    'owner': 'etl_operator',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': send_telegram_failure_notification,  # Включаем алерты
}


@dag(
    dag_id='etl_postgres_telegram_pipeline',
    default_args=default_args,
    description='ETL pipeline с использованием PostgreSQL и алертами в Telegram',
    schedule_interval='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['etl', 'postgres', 'telegram'],
    template_searchpath=[os.path.join(DAG_FOLDER, "sql")],
)
def etl_pipeline():

    # 1. Загрузка данных (имитация вызова скрипта или кастомного оператора для S3)
    @task()
    def extract_and_load_to_raw(excel_path: str, base_s3_key: str) -> str:
        """Извлекает данные из Excel и сохраняет в S3 в формате Parquet с меткой времени.

        Возвращает S3 URI.
        """
        # 1. Извлечение данных из Excel
        # TODO в реальной задаче коннект к API iiko или другому источнику данных, а не чтение из локального файла
        df = pd.read_excel(excel_path)

        # Генерируем метку времени
        now = datetime.now()
        timestamp_str = now.strftime("%Y%m%d_%H%M%S")
        iso_timestamp_str = now.isoformat()

        # Добавляем техническую колонку времени в DataFrame
        df["loaded_at"] = now

        # Меняем расширение на .parquet и добавляем временной префикс к имени файла
        key_parts = base_s3_key.split("/")
        filename = key_parts[-1]
        if "." in filename:
            filename = (
                    filename.rsplit(".", 1)[0] + ".parquet"
            )  # Заменяем .csv/.xlsx на .parquet
        else:
            filename = f"{filename}.parquet"

        key_parts[-1] = f"{timestamp_str}_{filename}"
        final_s3_key = "/".join(key_parts)

        # 2. Загрузка в S3 в формате Parquet (используем BytesIO для бинарных данных)
        s3_client = boto3.client("s3")
        parquet_buffer = io.BytesIO()

        # Запись в буфер (по умолчанию используется движок pyarrow)
        df.to_parquet(parquet_buffer, index=False, engine="pyarrow")

        s3_client.put_object(
            Bucket=S3_BUCKET,
            Key=final_s3_key,
            Body=parquet_buffer.getvalue(),
            Metadata={"loaded_at": iso_timestamp_str},
        )

        # Возвращаем путь к Parquet-файлу для следующей таски
        return f"s3://{S3_BUCKET}/{final_s3_key}"

    # 2. Очистка данных в слое STG (вызов SQL-скрипта в Postgres)
    @task
    def clean_stg(s3_path: str):
        """
        Читает Parquet из S3, очищает, трансформирует и перезаписывает в PostgreSQL.
        """
        # 1. Парсинг бакета и ключа из s3_path (формат s3://bucket-name/path/to/file.parquet)
        if s3_path.startswith("s3://"):
            s3_path = s3_path[5:]
        bucket_name, key = s3_path.split("/", 1)

        # 2. Скачивание файла из S3 в память
        s3_hook = S3Hook(aws_conn_id="aws_default")
        file_obj = s3_hook.get_key(key, bucket_name)
        file_content = file_obj.get()["Body"].read()

        # 3. Чтение в Pandas DataFrame
        df = pd.read_parquet(io.BytesIO(file_content))

        # 4. Применение функций очистки и трансформации
        df = clearance(df)
        df = transform(df)

        # Добавляем колонку времени загрузки, если её нет в датафрейме
        if "loaded_at" not in df.columns:
            df["loaded_at"] = datetime.now()

        # 5. Запись в PostgreSQL с предварительным TRUNCATE
        pg_hook = PostgresHook(postgres_conn_id="postgres_default")
        engine = pg_hook.get_sqlalchemy_engine()

        with engine.begin() as connection:
            # Очистка целевой таблицы
            connection.execute("TRUNCATE TABLE italy.raw_fact;")

            # Инсерт данных
            df.to_sql(
                name="raw_fact",
                schema="italy",
                con=connection,
                if_exists="append",
                index=False,
                method="multi"  # Оптимизация пакетной вставки
            )

    # 3. Валидация данных (Проверка качества данных перед загрузкой в Core)
    @task
    def validate_stg():
        """
        Выгружает данные из italy.raw_fact и валидирует их.
        Если validate() бросает Exception, таска падает, останавливая DAG.
        """
        # 1. Подключение к PostgreSQL
        pg_hook = PostgresHook(postgres_conn_id="postgres_default")

        # 2. Выгрузка всех данных из таблицы в DataFrame
        query = "SELECT * FROM italy.raw_fact;"
        df = pg_hook.get_pandas_df(sql=query)

        # 3. Запуск валидации
        # Если внутри validate() сработает raise, Airflow автоматически пометит таску как Failed
        validate(df)

        print(f"Валидация успешно пройдена. Проверено строк: {len(df)}")

    # 4. Загрузка в Core (Нормализация данных)
    load_core = PostgresOperator(
        task_id='load_to_core',
        postgres_conn_id='postgres_default',
        sql="load_core.sql"  # sql скрипт sql/load_core.sql содержит SQL для трансформации и загрузки данных в core слой
    )

    # 5. Агрегация данных (Слой Mart для BI)
    aggregate_mart = PostgresOperator(
        task_id='aggregate_to_mart',
        postgres_conn_id='postgres_default',
        sql="aggregate_mart.sql"  # sql скрипт sql/aggregate_mart.sql содержит SQL для агрегации данных в слой Mart
    )

    # 6. Отчетность и визуализация (Сигнал для BI)
    bi_reporting_ready = EmptyOperator(
        task_id='bi_reporting_ready',
    )

    # Построение цепочки зависимостей
    raw_data = extract_and_load_to_raw()

    # Связываем Python-task с PostgresOperator (используем >>)
    raw_data >> clean_stg >> validate_stg >> load_core >> aggregate_mart >> bi_reporting_ready


# Инициализация
dag_instance = etl_pipeline()
