-- sql/load_core.sql
BEGIN;

-- 1. Обновляем/наполняем справочник блюд
INSERT INTO italy.dim_dishes (dish_name, dish_category)
SELECT DISTINCT dish_name, dish_category
FROM italy.raw_fact
ON CONFLICT (dish_name) DO UPDATE
SET dish_category = EXCLUDED.dish_category;

-- 2. Наполняем справочник типов заказов
INSERT INTO italy.dim_order_types (order_type)
SELECT DISTINCT order_type
FROM italy.raw_fact
ON CONFLICT (order_type) DO NOTHING;

-- 3. Очищаем целевую таблицу фактов Core перед перезаливкой
TRUNCATE TABLE italy.fact_receipts RESTART IDENTITY CASCADE;

-- 4. Переносим данные в Core
INSERT INTO italy.fact_receipts (
    receipt_date,
    receipt_number,
    open_time,
    close_time,
    dish_id,
    order_type_id,
    dish_quantity,
    guest_count,
    discounted_amount_rub,
    loaded_at
)
SELECT
    rf.receipt_date,
    rf.receipt_number,
    rf.open_time,
    rf.close_time,
    d.dish_id,
    ot.order_type_id,
    rf.dish_quantity,
    rf.guest_count,
    rf.discounted_amount_rub,
    NOW()
FROM italy.raw_fact rf
JOIN italy.dim_dishes d ON rf.dish_name = d.dish_name
JOIN italy.dim_order_types ot ON rf.order_type = ot.order_type;

COMMIT;
