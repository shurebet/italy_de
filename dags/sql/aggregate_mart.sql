-- sql/aggregate_mart.sql
BEGIN;
-- 1. Очищаем целевую таблицу Mart перед перезаливкой
TRUNCATE TABLE italy.mart_receipts RESTART IDENTITY CASCADE;
-- 2. Заполняем витрину агрегированными данными
-- Компетенция BI аналитика: SQL, агрегатные функции, группировка данных
-- TODO
COMMIT