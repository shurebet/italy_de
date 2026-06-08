-- Создание схемы проекта
CREATE SCHEMA IF NOT EXISTS italy;

-- Создание таблицы сырых фактов
CREATE TABLE italy.raw_fact (
    receipt_date       DATE NOT NULL,
    receipt_number        BIGINT NOT NULL,
    open_time             TIMESTAMP NOT NULL,
    close_time            TIMESTAMP NOT NULL,
    dish_name             VARCHAR(255) NOT NULL,
    dish_category         VARCHAR(100) NOT NULL,
    order_type            VARCHAR(100) NOT NULL,
    dish_quantity         NUMERIC(10, 3) NOT NULL,
    guest_count           INTEGER NOT NULL,
    discounted_amount_rub NUMERIC(12, 2) NOT NULL,
    loaded_at             TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Создание индексов для оптимизации будущих аналитических запросов
CREATE INDEX IF NOT EXISTS idx_raw_fact_accounting_date ON italy.raw_fact(receipt_date);
CREATE INDEX IF NOT EXISTS idx_raw_fact_receipt_number ON italy.raw_fact(receipt_number);

-- [ВАШ СУЩЕСТВУЮЩИЙ КОД СОЗДАНИЯ SCHEMAS, RAW_FACT И ИНДЕКСОВ]

-- ====================================================================
-- ДОПОЛНЕНИЕ: Таблицы слоя Core (Нормализация данных)
-- ====================================================================

-- 1. Справочник блюд (Уникальность по dish_name)
CREATE TABLE IF NOT EXISTS italy.dim_dishes (
    dish_id       SERIAL PRIMARY KEY,
    dish_name     VARCHAR(255) NOT NULL UNIQUE,
    dish_category VARCHAR(100) NOT NULL
);

-- 2. Справочник типов заказов (Уникальность по order_type)
CREATE TABLE IF NOT EXISTS italy.dim_order_types (
    order_type_id SERIAL PRIMARY KEY,
    order_type    VARCHAR(100) NOT NULL UNIQUE
);

-- 3. Нормализованная таблица фактов Core
CREATE TABLE IF NOT EXISTS italy.fact_receipts (
    fact_id               BIGSERIAL PRIMARY KEY,
    receipt_date          DATE NOT NULL,
    receipt_number        BIGINT NOT NULL,
    open_time             TIMESTAMP NOT NULL,
    close_time            TIMESTAMP NOT NULL,
    dish_id               INTEGER NOT NULL REFERENCES italy.dim_dishes(dish_id),
    order_type_id         INTEGER NOT NULL REFERENCES italy.dim_order_types(order_type_id),
    dish_quantity         NUMERIC(10, 3) NOT NULL,
    guest_count           INTEGER NOT NULL,
    discounted_amount_rub NUMERIC(12, 2) NOT NULL,
    loaded_at             TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Индексы для нормализованной таблицы фактов (для ускорения будущих витрин)
CREATE INDEX IF NOT EXISTS idx_fact_receipts_date ON italy.fact_receipts(receipt_date);
CREATE INDEX IF NOT EXISTS idx_fact_receipts_dish ON italy.fact_receipts(dish_id);
CREATE INDEX IF NOT EXISTS idx_fact_receipts_order_type ON italy.fact_receipts(order_type_id);