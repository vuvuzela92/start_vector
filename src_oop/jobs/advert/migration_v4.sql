-- Выполнять после проверки загрузки v4 и резервной копии advert_stat.
-- DROP COLUMN без CASCADE остановит миграцию при наличии зависимых объектов.
BEGIN;
ALTER TABLE advert_stat
    DROP COLUMN atbs_pc,
    DROP COLUMN canceled_pc,
    DROP COLUMN clicks_pc,
    DROP COLUMN views_pc,
    DROP COLUMN orders_pc,
    DROP COLUMN shks_pc,
    DROP COLUMN atbs_android,
    DROP COLUMN canceled_android,
    DROP COLUMN clicks_android,
    DROP COLUMN views_android,
    DROP COLUMN orders_android,
    DROP COLUMN shks_android,
    DROP COLUMN atbs_ios,
    DROP COLUMN canceled_ios,
    DROP COLUMN clicks_ios,
    DROP COLUMN views_ios,
    DROP COLUMN orders_ios,
    DROP COLUMN shks_ios,
    DROP COLUMN sum_price_pc,
    DROP COLUMN sum_price_android,
    DROP COLUMN sum_price_ios,
    DROP COLUMN cr_pc,
    DROP COLUMN ctr_pc,
    DROP COLUMN cr_android,
    DROP COLUMN ctr_android,
    DROP COLUMN cr_ios,
    DROP COLUMN ctr_ios;
COMMIT;
