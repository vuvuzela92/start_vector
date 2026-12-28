import logging

import pandas as pd
from sqlalchemy import text

from src_oop.core.database import Database


logger = logging.getLogger(__name__)

# Ставки налога для условной прибыли до и после изменения с 1 июля 2026 года.
TAX_PERCENT_BEFORE_2026_07_01 = 8
TAX_PERCENT_FROM_2026_07_01 = 5
ACQUIRING_PERCENT = 3


class ArticleAnalyzeRepository:
    """Содержит SQL-запросы для формирования артикульного анализа."""

    @staticmethod
    def _safe_preview(
        df: pd.DataFrame,
        rows: int = 5,
        columns: list[str] | None = None,
    ) -> list[dict[str, object]]:
        """Возвращает компактный preview DataFrame для диагностических логов."""
        if df.empty:
            return []

        preview_df = df.copy()
        if columns is not None:
            available_columns = [column for column in columns if column in preview_df.columns]
            if available_columns:
                preview_df = preview_df.loc[:, available_columns]

        preview_df = preview_df.head(rows).copy()
        for column in preview_df.columns:
            if pd.api.types.is_datetime64_any_dtype(preview_df[column]):
                preview_df[column] = preview_df[column].astype(str)

        return preview_df.where(pd.notna(preview_df), None).to_dict(orient="records")

    def _log_fin_report_dataframe(
        self,
        df: pd.DataFrame,
        *,
        days_ago: int,
        days_to: int,
        sales_date_from: str,
        sales_date_to: str,
        expected_create_dt_from: str,
        expected_create_dt_to: str,
    ) -> None:
        """Логирует диагностику по данным из daily_fin_reports_full."""
        unique_accounts = (
            int(df["account"].nunique(dropna=True))
            if "account" in df.columns
            else 0
        )
        sales_sum = (
            float(pd.to_numeric(df["sales_revenue_rep"], errors="coerce").fillna(0).sum())
            if "sales_revenue_rep" in df.columns
            else 0.0
        )
        min_sales_date = (
            str(df["date"].min()) if "date" in df.columns and not df.empty else None
        )
        max_sales_date = (
            str(df["date"].max()) if "date" in df.columns and not df.empty else None
        )
        min_create_dt = (
            str(df["create_dt"].min()) if "create_dt" in df.columns and not df.empty else None
        )
        max_create_dt = (
            str(df["create_dt"].max()) if "create_dt" in df.columns and not df.empty else None
        )
        accounts_preview: list[str] = []
        if "account" in df.columns:
            unique_account_values = sorted(
                str(account)
                for account in df["account"].dropna().unique().tolist()
            )
            if len(unique_account_values) <= 20:
                accounts_preview = unique_account_values

        logger.info(
            "Логика дат для daily_fin_reports_full подтверждена | "
            "business_date_source=DATE(fin.date_from) | snapshot_date_source=DATE(fin.create_dt) | "
            "business_date_meaning=дата_продаж | snapshot_date_meaning=дата_формирования_отчёта",
        )

        logger.info(
            "Получены данные из daily_fin_reports_full | method=get_fin_report_stat | "
            "days_ago=%s | days_to=%s | sales_date_from=%s | sales_date_to=%s | "
            "expected_create_dt_from=%s | expected_create_dt_to=%s | shape=%s | rows=%s | "
            "columns=%s | sales_revenue_rep_sum=%s | unique_accounts=%s | "
            "min_sales_date=%s | max_sales_date=%s | min_create_dt=%s | max_create_dt=%s",
            days_ago,
            days_to,
            sales_date_from,
            sales_date_to,
            expected_create_dt_from,
            expected_create_dt_to,
            df.shape,
            len(df.index),
            list(df.columns),
            round(sales_sum, 2),
            unique_accounts,
            min_sales_date,
            max_sales_date,
            min_create_dt,
            max_create_dt,
        )

        if accounts_preview:
            logger.info(
                "Список аккаунтов из daily_fin_reports_full | method=get_fin_report_stat | accounts=%s",
            accounts_preview,
        )

        logger.info(
            "Смысл дат в выборке daily_fin_reports_full | method=get_fin_report_stat | "
            "date_column_source=DATE(fin.date_from) | create_dt_column_source=DATE(fin.create_dt) | "
            "min_date_from=%s | max_date_from=%s | min_create_dt=%s | max_create_dt=%s",
            min_sales_date,
            max_sales_date,
            min_create_dt,
            max_create_dt,
        )

        logger.info(
            "Предпросмотр данных из daily_fin_reports_full | method=get_fin_report_stat | preview=%s",
            self._safe_preview(
                df,
                rows=5,
                columns=[
                    "account",
                    "date",
                    "create_dt",
                    "article_id",
                    "sales_revenue_rep",
                    "wb_commission_rep",
                    "logistics",
                    "sales_count_rep",
                    "returns_count_rep",
                ],
            ),
        )

    def get_general_stat(self, days_ago: int, days_to: int) -> pd.DataFrame:
        """Возвращает общую статистику по артикулам за указанный период.

        Сумма и количество заказов в витрине должны приходить из одной строки
        funnel_daily: orders_sum и order_count. Это сохраняет согласованность
        суммы, количества и средней цены в историческом дневном блоке. Данные
        wb_order_feed по-прежнему используются для дополнительных метрик, где
        они предусмотрены текущим запросом, но не подменяют историческое
        количество заказов. Продажи берутся только из последнего финансового
        снимка: отсутствие записи означает NULL, а не нулевую продажу.
        Предварительная условная прибыль от продаж здесь использует только
        финансовые данные; итоговая прибыль будет пересчитана после привязки
        финансового отчёта к аккаунту товара.
        Запрос выполняется без параллельных воркеров PostgreSQL, чтобы снизить
        потребность в разделяемой памяти при историческом пересчёте.
        """
        logger.info(
            "Начато выполнение запроса общей статистики | method=get_general_stat | days_ago=%s | days_to=%s",
            days_ago,
            days_to,
        )
        query = text(f"""
            WITH raw_base AS (
                SELECT nm_id AS article_id, "date"
                FROM funnel_daily
                WHERE "date" BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'

                UNION ALL

                SELECT nm_id AS article_id, DATE(date_from) AS "date"
                FROM daily_fin_reports_full
                WHERE DATE(date_from) BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'

                UNION ALL

                SELECT article_id, "date"
                FROM sales
                WHERE "date" BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'

                UNION ALL

                SELECT nm_id AS article_id, created_at::date AS "date"
                FROM wb_order_feed
                WHERE status = 'created'
                    AND created_at::date BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days'
                    AND CURRENT_DATE - INTERVAL '{days_to} days'
            ),
            base AS (
                SELECT article_id, "date"
                FROM raw_base
                GROUP BY article_id, "date"
            )
            SELECT
                b.date,
                DATE_PART('week', b.date) AS week_num,
                DATE_PART('month', b.date) AS month_num,
                a.account,
                a.local_vendor_code,
                b.article_id,
                cd.subject_name,
                COALESCE(wbf.avg_price, o.avg_price, pd.avg_price, 0) AS price_with_disc,
                ord.spp,
                COALESCE(o.orders_sum, 0) AS orders_sum_rub,
                COALESCE(o.order_count, 0) AS orders_count,
                COALESCE(anpd.profit_by_orders, 0) AS profit_by_orders,

                COALESCE(o.order_count, 0) * (
                    COALESCE(wbf.avg_price, o.avg_price, pd.avg_price, 0) - (
                        (COALESCE(wbf.avg_price, o.avg_price, pd.avg_price, 0) / 100.0 * (
                            CASE
                                WHEN b.date < DATE '2026-07-01' THEN {TAX_PERCENT_BEFORE_2026_07_01}
                                ELSE {TAX_PERCENT_FROM_2026_07_01}
                            END + {ACQUIRING_PERCENT} +
                            CASE
                                WHEN b.date >= '2026-01-01' THEN ic_2026.fbo_individual_conditions
                                WHEN b.date BETWEEN '2025-01-01' AND '2025-12-31' THEN ic_2025.fbo_individual_conditions
                                ELSE 26
                            END)) + COALESCE(cp.purchase_price, 0)
                    )
                ) AS profit_by_cond_orders,

                -- Без финансовой записи оставляем NULL; реальный ноль отчёта сохраняем.
                CASE WHEN fin_sales.article_id IS NOT NULL
                    THEN COALESCE(fin_sales.sales_sum, 0) END AS sales_sum,
                CASE WHEN fin_sales.article_id IS NOT NULL
                    THEN COALESCE(fin_sales.sales_count, 0) END AS sales_count,

                ROUND(
                    COALESCE(fin_sales.sales_sum, 0) * (
                        1 - (
                            CASE
                                WHEN b.date < DATE '2026-07-01' THEN {TAX_PERCENT_BEFORE_2026_07_01}
                                ELSE {TAX_PERCENT_FROM_2026_07_01}
                            END +
                            CASE
                                WHEN b.date >= '2026-01-01' THEN ic_2026.fbo_individual_conditions
                                WHEN b.date BETWEEN '2025-01-01' AND '2025-12-31' THEN ic_2025.fbo_individual_conditions
                                ELSE 26
                            END
                        ) / 100.0
                    ) - COALESCE(fin_sales.acquiring_fee, 0)
                    - COALESCE(fin_sales.sales_count, 0) * COALESCE(cp.purchase_price, 0),
                    2
                ) AS profit_by_cond_sales,
                COALESCE(o.open_count, 0) AS open_card_count,
                COALESCE(o.cart_count, 0) AS add_to_cart_count,
                ROUND(COALESCE(o.cart_count, 0) / NULLIF(o.open_count::NUMERIC, 0), 2) * 100 AS to_cart_convers,
                ROUND(COALESCE(o.order_count, 0) / NULLIF(o.cart_count::NUMERIC, 0), 2) * 100 AS to_orders_convers,
                pami.manager, pami.promo_title, pami.promo_status,
                itr.central, itr.south, itr.privolzhskiy, itr.north_caucase,
                COALESCE(itr.total_quantity, ws.quantity) AS total_quantity,
                ord.central_fo_orders, ord.south_fo_orders, ord.privolzhskiy_fo_orders, ord.north_caucase_fo_orders, ord.far_eastern_fo_orders, ord.ural_fo_orders, ord.north_west_fo_orders, ord.syberian_fo_orders,
                cp.purchase_price,
                cwd.kgvp_marketplace,
                CASE
                    WHEN b.date >= '2026-01-01' THEN ic_2026.fbo_individual_conditions
                    WHEN b.date BETWEEN '2025-01-01' AND '2025-12-31' THEN ic_2025.fbo_individual_conditions
                    ELSE 26
                END AS ind_comission_fbo,
                pd.logistic_from_wb_wh_to_opp, ord.fbo_orders, ord.fbs_orders, cd.rating, hs.end_of_day_balance,
                ws.in_way_to_client, ws.in_way_from_client
            FROM base b
            LEFT JOIN article a ON a.nm_id = b.article_id
            LEFT JOIN card_data cd ON b.article_id = cd.article_id
            LEFT JOIN funnel_daily o ON o.nm_id = b.article_id AND o."date" = b."date"
            LEFT JOIN (
                SELECT
                    nm_id AS article_id,
                    created_at::date AS "date",
                    SUM(seller_price) AS orders_sum_rub,
                    COUNT(*) AS orders_count,
                    AVG(seller_price) AS avg_price
                FROM wb_order_feed
                WHERE status = 'created'
                    AND created_at::date BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days'
                    AND CURRENT_DATE - INTERVAL '{days_to} days'
                GROUP BY nm_id, created_at::date
            ) AS wbf ON wbf.article_id = b.article_id AND wbf."date" = b."date"
            LEFT JOIN (
                SELECT ord."date", ord.article_id, ROUND(AVG(ord.spp)) AS spp, ROUND(AVG(ord.price_with_disc)) AS price_with_disc,
                    SUM(CASE WHEN ord.oblast_okrug_name = 'Центральный федеральный округ' AND is_realization IS TRUE THEN 1 ELSE 0 END) AS central_fo_orders,
                    SUM(CASE WHEN ord.oblast_okrug_name = 'Южный федеральный округ' AND is_realization IS TRUE THEN 1 ELSE 0 END) AS south_fo_orders,
                    SUM(CASE WHEN ord.oblast_okrug_name = 'Приволжский федеральный округ' AND is_realization IS TRUE THEN 1 ELSE 0 END) AS privolzhskiy_fo_orders,
                    SUM(CASE WHEN ord.oblast_okrug_name = 'Северо-Кавказский федеральный округ' AND is_realization IS TRUE THEN 1 ELSE 0 END) AS north_caucase_fo_orders,
                    SUM(CASE WHEN ord.oblast_okrug_name = 'Дальневосточный федеральный округ' AND is_realization IS TRUE THEN 1 ELSE 0 END) AS far_eastern_fo_orders,
                    SUM(CASE WHEN ord.oblast_okrug_name = 'Уральский федеральный округ' AND is_realization IS TRUE THEN 1 ELSE 0 END) AS ural_fo_orders,
                    SUM(CASE WHEN ord.oblast_okrug_name = 'Северо-Западный федеральный округ' AND is_realization IS TRUE THEN 1 ELSE 0 END) AS north_west_fo_orders,
                    SUM(CASE WHEN ord.oblast_okrug_name = 'Сибирский федеральный округ' AND is_realization IS TRUE THEN 1 ELSE 0 END) AS syberian_fo_orders,
                    SUM(CASE WHEN ord.warehouse_type = 'Склад продавца' AND is_realization IS TRUE THEN 1 ELSE 0 END) AS fbs_orders,
                    SUM(CASE WHEN ord.warehouse_type = 'Склад WB' AND is_realization IS TRUE THEN 1 ELSE 0 END) AS fbo_orders
                FROM orders ord
                WHERE ord.date BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'
                GROUP BY ord.article_id, ord."date"
            ) AS ord ON ord.article_id = b.article_id AND ord."date" = b."date"
            LEFT JOIN (
                SELECT cp.local_vendor_code, ROUND(AVG(cp.purchase_price)) AS purchase_price, cp.date
                FROM cost_price cp
                WHERE cp.date BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'
                GROUP BY cp.date, cp.local_vendor_code
            ) cp ON cp.date = b."date" AND cp.local_vendor_code = a.local_vendor_code
            LEFT JOIN (
                SELECT anpd.article_id, SUM(anpd.sum_net_profit) AS profit_by_orders, anpd."date"
                FROM accurate_net_profit_data anpd
                WHERE anpd."date" BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'
                GROUP BY anpd.article_id, anpd."date"
            ) anpd ON anpd.article_id = b.article_id AND anpd."date" = b."date"
            LEFT JOIN (
                SELECT
                    DATE(financial_sales.date_from) AS date,
                    financial_sales.nm_id AS article_id,
                    SUM(CASE
                        WHEN financial_sales.doc_type_name = 'Продажа'
                            THEN financial_sales.retail_price_withdisc_rub
                        ELSE 0
                    END) - SUM(CASE
                        WHEN financial_sales.doc_type_name = 'Возврат'
                            THEN financial_sales.retail_price_withdisc_rub
                        ELSE 0
                    END) AS sales_sum,
                    SUM(
                        CASE
                            WHEN financial_sales.doc_type_name = 'Продажа'
                                THEN financial_sales.quantity
                            WHEN financial_sales.doc_type_name = 'Возврат'
                                THEN -financial_sales.quantity
                            ELSE 0
                        END
                    ) AS sales_count,
                    CASE
                        -- В 2026 году эквайринг учитывается по всем строкам отчёта с исходным знаком.
                        WHEN DATE(financial_sales.date_from) BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'
                            THEN SUM(COALESCE(financial_sales.acquiring_fee, 0))
                        ELSE SUM(CASE
                            WHEN financial_sales.doc_type_name = 'Продажа'
                                THEN COALESCE(financial_sales.acquiring_fee, 0)
                            WHEN financial_sales.doc_type_name = 'Возврат'
                                THEN -COALESCE(financial_sales.acquiring_fee, 0)
                            ELSE 0
                        END)
                    END AS acquiring_fee
                FROM daily_fin_reports_full financial_sales
                INNER JOIN (
                    SELECT
                        snapshot.account,
                        snapshot.nm_id AS article_id,
                        DATE(snapshot.date_from) AS date,
                        MAX(snapshot.create_dt) AS create_dt
                    FROM daily_fin_reports_full snapshot
                    WHERE DATE(snapshot.date_from) BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days'
                        AND CURRENT_DATE - INTERVAL '{days_to} days'
                        AND snapshot.nm_id IS NOT NULL
                    GROUP BY snapshot.account, snapshot.nm_id, DATE(snapshot.date_from)
                ) latest_snapshot
                    ON latest_snapshot.account = financial_sales.account
                    AND latest_snapshot.article_id = financial_sales.nm_id
                    AND latest_snapshot.date = DATE(financial_sales.date_from)
                    AND latest_snapshot.create_dt = financial_sales.create_dt
                WHERE DATE(financial_sales.date_from) BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days'
                    AND CURRENT_DATE - INTERVAL '{days_to} days'
                    AND financial_sales.nm_id IS NOT NULL
                GROUP BY DATE(financial_sales.date_from), financial_sales.nm_id
            ) fin_sales ON fin_sales.article_id = b.article_id
                AND fin_sales.date = b.date
            LEFT JOIN (
                SELECT pami.date, pami.nm_id, pami.manager, pami.promo_title, pami.promo_status
                FROM promo_and_managers_info AS pami
                WHERE pami.date BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'
            ) pami ON pami.nm_id = b.article_id AND pami."date" = b."date"
            LEFT JOIN (
                SELECT itr.article_id, itr.date,
                    SUM(CASE WHEN itr.federal_district = 'Центральный' THEN quantity ELSE 0 END) AS central,
                    SUM(CASE WHEN itr.federal_district = 'Южный' THEN quantity ELSE 0 END) AS south,
                    SUM(CASE WHEN itr.federal_district = 'Приволжский' THEN quantity ELSE 0 END) AS privolzhskiy,
                    SUM(CASE WHEN itr.federal_district = 'Северо-Кавказский' THEN quantity ELSE 0 END) AS north_caucase,
                    SUM(quantity) AS total_quantity
                FROM inventory_turnover_by_reg AS itr
                WHERE itr.date BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'
                GROUP BY itr.article_id, itr.date
            ) itr ON itr.article_id = b.article_id AND itr."date" = b."date"
            LEFT JOIN (
                SELECT date, subject_name, AVG(kgvp_marketplace) AS kgvp_marketplace
                FROM comission_wb_data
                WHERE date BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'
                GROUP BY date, subject_name
            ) cwd ON cwd."date" = b."date" AND cwd.subject_name = cd.subject_name
            LEFT JOIN (
                SELECT ic_2026.subject_name, AVG(ic_2026.fbo_individual_conditions) AS fbo_individual_conditions, ic_2026.date_from, ic_2026.date_to
                FROM individual_conditions ic_2026
                WHERE ic_2026.date_from >= '2026-01-01'
                GROUP BY ic_2026.subject_name, ic_2026.date_from, ic_2026.date_to
            ) ic_2026 ON ic_2026.subject_name = cd.subject_name AND b.date BETWEEN ic_2026.date_from AND ic_2026.date_to
            LEFT JOIN (
                SELECT ic_2025.subject_name, AVG(ic_2025.fbo_individual_conditions) AS fbo_individual_conditions, ic_2025.date_from, ic_2025.date_to
                FROM individual_conditions ic_2025
                WHERE ic_2025.date_from BETWEEN '2025-01-01' AND '2025-12-31'
                GROUP BY ic_2025.subject_name, ic_2025.date_from, ic_2025.date_to
            ) ic_2025 ON ic_2025.subject_name = cd.subject_name AND b.date BETWEEN ic_2025.date_from AND ic_2025.date_to
            LEFT JOIN (
                SELECT
                    date,
                    pd.article_id,
                    AVG(pd.discounted_price) AS avg_price,
                    AVG(pd.logistic_from_wb_wh_to_opp) AS logistic_from_wb_wh_to_opp
                FROM prices_data pd
                WHERE date BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'
                GROUP BY date, pd.article_id
            ) pd ON pd.article_id = b.article_id AND pd."date" = b."date"
            LEFT JOIN (
                SELECT DATE(ws.created_at) AS date, ws.nm_id, SUM(ws.in_way_to_client) AS in_way_to_client, SUM(ws.in_way_from_client) AS in_way_from_client, SUM(quantity) AS quantity
                FROM wb_stock ws
                WHERE DATE(ws.created_at) BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'
                GROUP BY date, ws.nm_id
            ) ws ON ws.nm_id = b.article_id AND ws."date" = b."date"
            LEFT JOIN (
                SELECT hs.transaction_date, hs.end_of_day_balance, hs.wild
                FROM historical_stocks_fbs_service hs
                WHERE DATE(hs.transaction_date) BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days' AND CURRENT_DATE - INTERVAL '{days_to} days'
            ) hs ON hs.wild = a.local_vendor_code AND hs.transaction_date = b.date
            ORDER BY b."date" DESC, orders_sum_rub DESC;""")
        # Настройка действует только в этой транзакции, а не на всём пуле.
        with Database.get_engine().begin() as connection:
            connection.execute(text("SET LOCAL max_parallel_workers_per_gather = 0"))
            df = pd.read_sql(query, connection)
        logger.info(
            "Запрос общей статистики выполнен | method=get_general_stat | rows=%s | columns=%s",
            len(df.index),
            list(df.columns),
        )
        if "sales_count" in df.columns:
            sales_count = pd.to_numeric(df["sales_count"], errors="coerce").fillna(0)
            sales_sum = (
                pd.to_numeric(df["sales_sum"], errors="coerce").fillna(0)
                if "sales_sum" in df.columns
                else pd.Series(dtype="float64")
            )
            profit_by_cond_sales = (
                pd.to_numeric(df["profit_by_cond_sales"], errors="coerce").fillna(0)
                if "profit_by_cond_sales" in df.columns
                else pd.Series(dtype="float64")
            )
            logger.info(
                "Диагностика profit_by_cond_sales после загрузки | "
                "строк с продажами=%s | сумма sales_sum=%s | "
                "сумма profit_by_cond_sales=%s",
                int((sales_count > 0).sum()),
                float(sales_sum.sum()),
                float(profit_by_cond_sales.sum()),
            )
        return df

    def get_fin_report_stat(self, days_ago: int, days_to: int) -> pd.DataFrame:
        """Возвращает финансовые метрики по аккаунту, товару и дате.

        Выручка и количество продаж рассчитываются по финансовому отчёту:
        продажи прибавляются, возвраты вычитаются. В 2026 году эквайринг
        суммируется по всем строкам отчёта с исходным знаком; вне 2026 года
        сохраняется прежний расчёт: продажи минус возвраты. Количество
        возвратов возвращается отдельно для контроля.
        """
        sales_date_from = f"CURRENT_DATE - INTERVAL '{days_ago} days'"
        sales_date_to = f"CURRENT_DATE - INTERVAL '{days_to} days'"
        expected_create_dt_from = f"CURRENT_DATE - INTERVAL '{max(days_ago - 1, 0)} days'"
        expected_create_dt_to = f"CURRENT_DATE - INTERVAL '{max(days_to - 1, 0)} days'"

        logger.info(
            "Начато получение данных из daily_fin_reports_full | method=get_fin_report_stat | "
            "days_ago=%s | days_to=%s | sales_date_from=%s | sales_date_to=%s | "
            "expected_create_dt_from=%s | expected_create_dt_to=%s",
            days_ago,
            days_to,
            sales_date_from,
            sales_date_to,
            expected_create_dt_from,
            expected_create_dt_to,
        )
        logger.info(
            "Для daily_fin_reports_full дата продаж отбирается по DATE(fin.date_from), "
            "а create_dt используется только для выбора последнего доступного snapshot отчёта."
        )

        query = text(f"""
            WITH fin_filtered AS (
                SELECT
                    fin.account,
                    fin.nm_id AS article_id,
                    DATE(fin.date_from) AS date,
                    DATE(fin.create_dt) AS create_dt,
                    fin.supplier_oper_name,
                    fin.doc_type_name,
                    fin.bonus_type_name,
                    fin.retail_price_withdisc_rub,
                    fin.acquiring_fee,
                    fin.ppvz_for_pay,
                    fin.delivery_rub,
                    fin.quantity,
                    fin.return_amount
                FROM daily_fin_reports_full fin
                WHERE DATE(fin.date_from) BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days'
                    AND CURRENT_DATE - INTERVAL '{days_to} days'
                    AND fin.nm_id IS NOT NULL
            ),
            fin_latest_snapshot AS (
                SELECT
                    account,
                    article_id,
                    date,
                    MAX(create_dt) AS create_dt
                FROM fin_filtered
                GROUP BY account, article_id, date
            )
            SELECT
                fin.account,
                fin.date,
                fin.article_id,
                snapshot.create_dt,
                SUM(CASE WHEN fin.doc_type_name = 'Продажа' THEN fin.retail_price_withdisc_rub ELSE 0 END) -
                SUM(CASE WHEN fin.doc_type_name = 'Возврат' THEN fin.retail_price_withdisc_rub ELSE 0 END) AS sales_revenue_rep,
                SUM(CASE WHEN fin.supplier_oper_name = 'Продажа' THEN fin.ppvz_for_pay ELSE 0 END) -
                SUM(CASE WHEN fin.supplier_oper_name = 'Возврат' THEN fin.ppvz_for_pay ELSE 0 END) -
                (
                    SUM(CASE WHEN fin.supplier_oper_name = 'Продажа' THEN fin.ppvz_for_pay ELSE 0 END) -
                    SUM(CASE WHEN fin.supplier_oper_name = 'Коррекция продаж' THEN fin.ppvz_for_pay ELSE 0 END) +
                    SUM(CASE WHEN fin.supplier_oper_name = 'Добровольная компенсация при возврате' THEN fin.ppvz_for_pay ELSE 0 END) +
                    SUM(CASE WHEN fin.supplier_oper_name = 'Коррекция возвратов' THEN fin.ppvz_for_pay ELSE 0 END) -
                    SUM(CASE WHEN fin.supplier_oper_name = 'Возврат' THEN fin.ppvz_for_pay ELSE 0 END) +
                    SUM(CASE WHEN fin.supplier_oper_name = 'Компенсация ущерба' THEN fin.ppvz_for_pay ELSE 0 END) +
                    SUM(CASE WHEN fin.supplier_oper_name = 'Корректировка эквайринга' THEN fin.ppvz_for_pay ELSE 0 END)
                ) AS wb_commission_rep,
                SUM(CASE WHEN fin.supplier_oper_name = 'Логистика' THEN fin.delivery_rub ELSE 0 END) +
                SUM(CASE WHEN fin.supplier_oper_name = 'Коррекция логистики' THEN fin.delivery_rub ELSE 0 END) AS logistics,
                SUM(CASE WHEN fin.doc_type_name = 'Продажа' THEN fin.quantity ELSE 0 END) -
                SUM(CASE WHEN fin.doc_type_name = 'Возврат' THEN fin.quantity ELSE 0 END) AS sales_count_rep,
                SUM(CASE WHEN fin.doc_type_name = 'Возврат' THEN fin.quantity ELSE 0 END) AS returns_count_rep,
                CASE
                    -- В 2026 году эквайринг учитывается по всем строкам отчёта с исходным знаком.
                    WHEN fin.date BETWEEN DATE '2026-01-01' AND DATE '2026-12-31'
                        THEN SUM(COALESCE(fin.acquiring_fee, 0))
                    ELSE SUM(CASE
                        WHEN fin.doc_type_name = 'Продажа' THEN COALESCE(fin.acquiring_fee, 0)
                        WHEN fin.doc_type_name = 'Возврат' THEN -COALESCE(fin.acquiring_fee, 0)
                        ELSE 0
                    END)
                END AS acquiring_fee_rep
            FROM fin_filtered fin
            INNER JOIN fin_latest_snapshot snapshot
                ON snapshot.account = fin.account
                AND snapshot.article_id = fin.article_id
                AND snapshot.date = fin.date
                AND snapshot.create_dt = fin.create_dt
            GROUP BY fin.account, fin.date, fin.article_id, snapshot.create_dt
            ORDER BY fin.date DESC, sales_revenue_rep DESC;
        """)

        df = Database.read_sql_to_dataframe(query)

        if df.empty:
            df = pd.DataFrame(
                columns=[
                    "account",
                    "date",
                    "article_id",
                    "create_dt",
                    "sales_revenue_rep",
                    "wb_commission_rep",
                    "logistics",
                    "sales_count_rep",
                    "returns_count_rep",
                    "acquiring_fee_rep",
                ]
            )

        self._log_fin_report_dataframe(
            df,
            days_ago=days_ago,
            days_to=days_to,
            sales_date_from=sales_date_from,
            sales_date_to=sales_date_to,
            expected_create_dt_from=expected_create_dt_from,
            expected_create_dt_to=expected_create_dt_to,
        )
        return df

    def get_adv_stat(self, days_ago: int, days_to: int) -> pd.DataFrame:
        """Возвращает рекламную статистику по артикулам за указанный период.

        Каждое списание кампании относится не более чем к одному артикулу.
        Приоритет имеет единственный артикул с показами или кликами в день
        списания. Если дневной активности нет или она неоднозначна, применяется
        единственный лидер кампании за календарный год при активности не менее
        7 дней и доле не менее 95% как показов, так и кликов. Год лидера
        определяется датой списания; неоднозначные расходы не распределяются.
        """
        logger.info(
            "Начато выполнение запроса рекламной статистики | method=get_adv_stat | days_ago=%s | days_to=%s",
            days_ago,
            days_to,
        )
        query = text(f"""WITH spend_agg AS (
                SELECT
                    advert_id AS campaign_id,
                    date,
                    SUM(upd_sum) AS adv_spend,
                    SUM(upd_sum) FILTER (
                        WHERE payment_type IN ('Бонусы', 'Кэшбэк')
                    ) AS bonuses
                FROM advert_spend
                WHERE date BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days'
                    AND CURRENT_DATE - INTERVAL '{days_to} days'
                GROUP BY advert_id, date
            ),
            campaign_articles AS (
                SELECT
                    campaign_id,
                    date,
                    article_id,
                    SUM(COALESCE(clicks, 0)) AS clicks,
                    SUM(COALESCE("views", 0)) AS views,
                    ROUND(AVG(cpc), 2) AS cpc,
                    ROUND(AVG(cpm), 2) AS cpm
                FROM advert_stat
                WHERE date BETWEEN CURRENT_DATE - INTERVAL '{days_ago} days'
                    AND CURRENT_DATE - INTERVAL '{days_to} days'
                  AND article_id > 0
                GROUP BY campaign_id, date, article_id
            ),
            active_articles AS (
                SELECT *
                FROM campaign_articles
                WHERE clicks > 0 OR views > 0
            ),
            daily_choice AS (
                SELECT
                    campaign_id,
                    date,
                    MIN(article_id) AS article_id
                FROM active_articles
                GROUP BY campaign_id, date
                HAVING COUNT(*) = 1
            ),
            year_activity AS (
                SELECT
                    campaign_id,
                    article_id,
                    spend_year,
                    COUNT(*) FILTER (WHERE clicks > 0 OR views > 0) AS active_days,
                    SUM(views) AS views,
                    SUM(clicks) AS clicks
                FROM (
                    SELECT
                        campaign_id,
                        article_id,
                        date,
                        DATE_TRUNC('year', date)::date AS spend_year,
                        SUM(COALESCE(clicks, 0)) AS clicks,
                        SUM(COALESCE("views", 0)) AS views
                    FROM advert_stat
                    WHERE DATE_TRUNC('year', date)::date IN (
                        SELECT DISTINCT DATE_TRUNC('year', date)::date FROM spend_agg
                    )
                      AND article_id > 0
                    GROUP BY campaign_id, article_id, date
                ) annual_daily
                GROUP BY campaign_id, article_id, spend_year
            ),
            ranked_year AS (
                SELECT
                    y.*,
                    COUNT(*) OVER (PARTITION BY campaign_id, spend_year) AS article_count,
                    SUM(views) OVER (PARTITION BY campaign_id, spend_year) AS total_views,
                    SUM(clicks) OVER (PARTITION BY campaign_id, spend_year) AS total_clicks,
                    ROW_NUMBER() OVER (
                        PARTITION BY campaign_id, spend_year
                        ORDER BY active_days DESC, views DESC, clicks DESC, article_id
                    ) AS position
                FROM year_activity y
            ),
            year_choice AS (
                SELECT campaign_id, spend_year, article_id
                FROM ranked_year
                WHERE position = 1
                  AND (
                      article_count = 1
                      OR (
                          active_days >= 7
                          AND views >= total_views * 0.95
                          AND (total_clicks = 0 OR clicks >= total_clicks * 0.95)
                      )
                  )
            ),
            assigned_spend AS (
                SELECT
                    s.date,
                    COALESCE(d.article_id, y.article_id) AS article_id,
                    s.adv_spend,
                    s.bonuses
                FROM spend_agg s
                LEFT JOIN daily_choice d
                  ON d.campaign_id = s.campaign_id AND d.date = s.date
                LEFT JOIN year_choice y
                  ON y.campaign_id = s.campaign_id
                 AND y.spend_year = DATE_TRUNC('year', s.date)::date
                WHERE d.article_id IS NOT NULL OR y.article_id IS NOT NULL
            ),
            stat_by_article AS (
                SELECT
                    article_id,
                    date,
                    SUM(clicks) AS clicks,
                    SUM(views) AS views,
                    ROUND(AVG(cpc), 2) AS cpc,
                    ROUND(AVG(cpm), 2) AS cpm
                FROM campaign_articles
                GROUP BY article_id, date
            ),
            spend_by_article AS (
                SELECT
                    article_id,
                    date,
                    SUM(adv_spend) AS adv_spend,
                    SUM(bonuses) AS bonuses
                FROM assigned_spend
                GROUP BY article_id, date
            )
            SELECT
                st.article_id,
                st.date,
                st.clicks,
                st.views,
                ROUND((st.clicks::NUMERIC / NULLIF(st.views, 0)) * 100, 2) AS ctr,
                st.cpc,
                st.cpm,
                sp.adv_spend,
                sp.bonuses
            FROM stat_by_article st
            LEFT JOIN spend_by_article sp
              ON sp.article_id = st.article_id AND sp.date = st.date;""")
        df = Database.read_sql_to_dataframe(query)
        logger.info(
            "Запрос рекламной статистики выполнен | method=get_adv_stat | rows=%s | columns=%s",
            len(df.index),
            list(df.columns),
        )
        return df

    def get_all_goods_directory(self) -> pd.DataFrame:
        """Возвращает полный справочник товаров без фильтрации по датам."""
        logger.info("Начато получение полного справочника товаров | method=get_all_goods_directory")
        query = text("""
            SELECT DISTINCT a.nm_id AS article_id, a.account, a.local_vendor_code, cd.subject_name
            FROM article a
            LEFT JOIN card_data cd ON a.nm_id = cd.article_id
        """)
        df = Database.read_sql_to_dataframe(query)
        logger.info(
            "Справочник товаров получен | method=get_all_goods_directory | rows=%s | columns=%s",
            len(df.index),
            list(df.columns),
        )
        return df
