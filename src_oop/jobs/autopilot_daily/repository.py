from __future__ import annotations

import logging
from datetime import date, timedelta

import pandas as pd
from sqlalchemy import text

from src_oop.core.database import Database

logger = logging.getLogger(__name__)


class AutopilotDailyRepository:
    """Слой чтения данных PostgreSQL для дневного автопилота.

    Бизнес-логика:
    изолирует SQL для дневных метрик ПУ, исторических средних, средних позиций,
    справочника артикулов и заказов Сопоста. Так orchestration-код не смешивает
    правила Google Sheets с правилами получения данных из БД.
    """

    def __init__(self, database_cls: type[Database] = Database) -> None:
        """Создает repository дневного автопилота.

        Бизнес-логика:
        позволяет подменять подключение к PostgreSQL в тестах и проверять
        расчетные сценарии без реальной записи или чтения production-БД.
        """
        self.database_cls = database_cls

    def fetch_current_metrics(self, report_date: date | None = None) -> pd.DataFrame:
        """Читает текущие дневные метрики за последние 6 завершенных дней.

        Бизнес-логика:
        дневной ПУ показывает завершенные дни, поэтому запрос исключает текущую
        дату и берет период от даты отчёта минус 6 дней до вчера. Процентные
        метрики сохраняются как доли, потому что форматирование процентов
        выполняется средствами Google Sheets. Историческая скидка WB (`spp`)
        берется напрямую из `orders`: значения агрегируются по дате и артикулу,
        чтобы несколько заказов одного артикула не дублировали дневную метрику.
        Если `price_with_disc` отсутствует или равен нулю, цена берется из
        `prices_data.discounted_price`, предварительно усредненной по дате и
        артикулу.
        """
        report_date = report_date or date.today()
        query = text(
            """
            WITH daily_spp AS (
                SELECT
                    date,
                    article_id,
                    ROUND(AVG(spp)) AS spp
                FROM orders
                WHERE date BETWEEN CAST(:report_date AS DATE) - INTERVAL '6 days'
                    AND CAST(:report_date AS DATE) - INTERVAL '1 days'
                GROUP BY date, article_id
            ),
            daily_prices AS (
                SELECT
                    date,
                    article_id,
                    AVG(discounted_price) AS avg_discounted_price
                FROM prices_data
                WHERE date BETWEEN CAST(:report_date AS DATE) - INTERVAL '6 days'
                    AND CAST(:report_date AS DATE) - INTERVAL '1 days'
                GROUP BY date, article_id
            )
            SELECT
                metrics.date,
                metrics.article_id,
                metrics.subject_name,
                metrics.account,
                metrics.local_vendor_code,
                metrics.orders_sum_rub,
                metrics.orders_count,
                metrics.adv_spend,
                COALESCE(
                    NULLIF(metrics.price_with_disc, 0),
                    daily_prices.avg_discounted_price
                ) AS price_with_disc,
                ROUND(daily_spp.spp / 100, 5) AS spp,
                metrics.total_quantity,
                metrics.profit_by_cond_orders,
                metrics.views,
                metrics.clicks,
                ROUND(metrics.ctr / 100, 5) AS ctr,
                ROUND(metrics.to_cart_convers / 100, 5) AS to_cart_convers,
                ROUND(metrics.to_orders_convers / 100, 5) AS to_orders_convers,
                metrics.add_to_cart_count,
                metrics.open_card_count,
                metrics.cpc,
                metrics.rating,
                CASE
                    WHEN metrics.orders_count = 0 THEN metrics.adv_spend
                    ELSE ROUND(metrics.adv_spend / metrics.orders_count, 2)
                END AS cpo,
                CASE WHEN metrics.promo_title != '' THEN 1 ELSE 0 END AS promo_status,
                metrics.profit_by_cond_orders - metrics.adv_spend AS net_profit_after_ad,
                CASE
                    WHEN metrics.orders_sum_rub = 0 THEN 1
                    ELSE ROUND(metrics.adv_spend / metrics.orders_sum_rub, 2)
                END AS advertising_cost_share,
                CASE
                    WHEN metrics.views = 0 THEN 0
                    ELSE ROUND(metrics.adv_spend / metrics.views * 1000, 2)
                END AS cpm,
                metrics.open_card_count - metrics.clicks AS organic
            FROM orders_articles_analyze AS metrics
            LEFT JOIN daily_spp
                ON daily_spp.date = metrics.date
                AND daily_spp.article_id = metrics.article_id
            LEFT JOIN daily_prices
                ON daily_prices.date = metrics.date
                AND daily_prices.article_id = metrics.article_id
            WHERE metrics.date BETWEEN CAST(:report_date AS DATE) - INTERVAL '6 days'
                AND CAST(:report_date AS DATE) - INTERVAL '1 days'
            """
        )
        dataframe = self.database_cls.read_sql_to_dataframe(
            query,
            {"report_date": report_date},
        )
        logger.info(
            "Текущие дневные метрики ПУ загружены из PostgreSQL: rows=%s",
            len(dataframe.index),
        )
        return dataframe

    def fetch_historical_ad_spend(self, report_date: date) -> float:
        """Возвращает итоговые рекламные затраты закрытого дня из advert_spend.

        Бизнес-правило: для 24-го часа нужен исторический итог, поэтому
        накопительный ответ Cometa и значение из текущей дневной витрины не
        используются. Источником являются строки WB, сохранённые в PostgreSQL.
        """
        query = """
            SELECT COALESCE(SUM(upd_sum), 0) AS adv_spend
            FROM advert_spend
            WHERE date::date = :report_date
        """
        rows = self.database_cls.read_sql_to_dict(
            query,
            params={"report_date": report_date},
        )
        spend = float(rows[0].get("adv_spend") or 0) if rows else 0.0
        logger.info(
            "Исторические затраты для 24-го часа загружены из advert_spend: "
            "date=%s adv_spend=%s",
            report_date.isoformat(),
            spend,
        )
        return spend

    def fetch_history_metrics(self) -> pd.DataFrame:
        """Читает исторические средние метрики для дневного ПУ.

        Бизнес-логика:
        сохраняет legacy-окна: средние за предыдущую неделю и средняя/медианная
        цена за последние 30 дней. `SELECT *` не используется, чтобы порядок и
        состав колонок был явно контролируемым перед записью в ПУ.
        """
        query = text(
            """
            WITH week_metrics AS (
                SELECT
                    article_id,
                    ROUND(AVG(orders_sum_rub), 2) AS avg_orders_sum_rub,
                    ROUND(AVG(orders_count), 2) AS avg_orders_count,
                    ROUND(AVG(adv_spend), 2) AS avg_adv_spend,
                    ROUND(AVG(price_with_disc), 2) AS avg_price_with_disc,
                    ROUND(AVG(spp) / 100, 5) AS avg_spp,
                    ROUND(AVG(total_quantity), 2) AS avg_total_quantity,
                    ROUND(AVG(profit_by_cond_orders), 2) AS avg_profit_by_cond_orders,
                    ROUND(AVG(views), 2) AS avg_views,
                    ROUND(AVG(clicks), 2) AS avg_clicks,
                    ROUND(AVG(ctr) / 100, 5) AS avg_ctr,
                    ROUND(AVG(to_cart_convers) / 100, 5) AS avg_to_cart_convers,
                    ROUND(AVG(to_orders_convers) / 100, 5) AS avg_to_orders_convers,
                    ROUND(AVG(add_to_cart_count), 2) AS avg_add_to_cart_count,
                    ROUND(AVG(open_card_count), 2) AS avg_open_card_count,
                    ROUND(AVG(cpc), 2) AS avg_cpc,
                    ROUND(AVG(rating), 2) AS avg_rating,
                    ROUND(AVG(profit_by_cond_orders), 2) - ROUND(AVG(adv_spend), 2)
                        AS avg_net_profit_after_ad,
                    ROUND(SUM(adv_spend) * 1000.0 / NULLIF(SUM(views), 0), 2)
                        AS avg_cpm,
                    ROUND(AVG(open_card_count - clicks), 2) AS avg_organic,
                    CASE
                        WHEN SUM(orders_sum_rub) = 0 THEN 1
                        ELSE ROUND(SUM(adv_spend) / SUM(orders_sum_rub), 2)
                    END AS avg_advertising_cost_share,
                    CASE
                        WHEN SUM(orders_count) = 0 THEN SUM(adv_spend)
                        ELSE ROUND(SUM(adv_spend) / SUM(orders_count), 2)
                    END AS avg_cpo
                FROM orders_articles_analyze
                WHERE date >= CURRENT_DATE - INTERVAL '2 weeks' + INTERVAL '1 day'
                    AND date < CURRENT_DATE - INTERVAL '1 week' + INTERVAL '1 day'
                GROUP BY article_id
            ),
            month_metrics AS (
                SELECT
                    article_id,
                    ROUND(AVG(price_with_disc), 2) AS month_avg_price_with_disc,
                    percentile_cont(0.5) WITHIN GROUP (ORDER BY price_with_disc)
                        AS month_median_price_with_disc
                FROM orders_articles_analyze
                WHERE date > CURRENT_DATE - INTERVAL '1 month'
                GROUP BY article_id
            )
            SELECT
                week_metrics.article_id,
                week_metrics.avg_orders_sum_rub,
                week_metrics.avg_orders_count,
                week_metrics.avg_adv_spend,
                week_metrics.avg_price_with_disc,
                week_metrics.avg_spp,
                week_metrics.avg_total_quantity,
                week_metrics.avg_profit_by_cond_orders,
                week_metrics.avg_views,
                week_metrics.avg_clicks,
                week_metrics.avg_ctr,
                week_metrics.avg_to_cart_convers,
                week_metrics.avg_to_orders_convers,
                week_metrics.avg_add_to_cart_count,
                week_metrics.avg_open_card_count,
                week_metrics.avg_cpc,
                week_metrics.avg_rating,
                week_metrics.avg_net_profit_after_ad,
                week_metrics.avg_cpm,
                week_metrics.avg_organic,
                week_metrics.avg_advertising_cost_share,
                week_metrics.avg_cpo,
                month_metrics.month_avg_price_with_disc,
                month_metrics.month_median_price_with_disc
            FROM week_metrics
            JOIN month_metrics ON week_metrics.article_id = month_metrics.article_id
            """
        )
        dataframe = self.database_cls.read_sql_to_dataframe(query)
        logger.info(
            "Исторические метрики ПУ загружены из PostgreSQL: rows=%s",
            len(dataframe.index),
        )
        return dataframe

    def fetch_sales_growth_metrics(self) -> pd.DataFrame:
        """Читает расчетные показатели продаж и затрат для колонок BE:BG и BX дневного ПУ.

        Бизнес-логика:
        `Рост продаж 2 дня` сравнивает сумму заказов за вчера с позавчера, а
        `Рост продаж 2 недели` сравнивает последние 7 завершенных дней с
        предыдущими 7 завершенными днями. Результат возвращается как доля для
        процентного формата Google Sheets; при нулевой базе остается пропуск.
        `Дней подряд в просадке` считает непрерывную серию завершенных дней,
        заканчивающуюся вчера, где сумма заказов ниже предыдущего календарного
        дня. Расчет ограничен последними 30 завершенными днями.
        `Динамика затрат` показывает отношение рекламных затрат из колонки `BV`
        к затратам из колонки `BU`, то есть вчерашнего завершенного дня к
        позавчерашнему; при нулевой базе остается пропуск.
        """
        query = text(
            """
            WITH daily_sales AS (
                SELECT
                    article_id,
                    date::date AS date,
                    SUM(orders_sum_rub) AS orders_sum_rub,
                    SUM(adv_spend) AS adv_spend
                FROM orders_articles_analyze
                WHERE date >= CURRENT_DATE - INTERVAL '31 days'
                    AND date < CURRENT_DATE
                GROUP BY article_id, date::date
            ),
            sales AS (
                SELECT
                    article_id,
                    SUM(
                        CASE
                            WHEN date = CURRENT_DATE - INTERVAL '1 day'
                            THEN orders_sum_rub
                            ELSE 0
                        END
                    ) AS yesterday_orders_sum,
                    SUM(
                        CASE
                            WHEN date = CURRENT_DATE - INTERVAL '2 days'
                            THEN orders_sum_rub
                            ELSE 0
                        END
                    ) AS day_before_orders_sum,
                    SUM(
                        CASE
                            WHEN date = CURRENT_DATE - INTERVAL '1 day'
                            THEN adv_spend
                            ELSE 0
                        END
                    ) AS yesterday_adv_spend,
                    SUM(
                        CASE
                            WHEN date = CURRENT_DATE - INTERVAL '2 days'
                            THEN adv_spend
                            ELSE 0
                        END
                    ) AS day_before_adv_spend,
                    SUM(
                        CASE
                            WHEN date >= CURRENT_DATE - INTERVAL '7 days'
                                AND date < CURRENT_DATE
                            THEN orders_sum_rub
                            ELSE 0
                        END
                    ) AS last_week_orders_sum,
                    SUM(
                        CASE
                            WHEN date >= CURRENT_DATE - INTERVAL '14 days'
                                AND date < CURRENT_DATE - INTERVAL '7 days'
                            THEN orders_sum_rub
                            ELSE 0
                        END
                    ) AS previous_week_orders_sum
                FROM daily_sales
                WHERE date >= CURRENT_DATE - INTERVAL '14 days'
                GROUP BY article_id
            ),
            decline_flags AS (
                SELECT
                    article_id,
                    date,
                    CASE
                        WHEN orders_sum_rub < LAG(orders_sum_rub) OVER (
                            PARTITION BY article_id
                            ORDER BY date
                        )
                        THEN 1
                        ELSE 0
                    END AS is_decline
                FROM daily_sales
            ),
            decline_groups AS (
                SELECT
                    article_id,
                    date,
                    is_decline,
                    SUM(CASE WHEN is_decline = 0 THEN 1 ELSE 0 END) OVER (
                        PARTITION BY article_id
                        ORDER BY date DESC
                    ) AS stop_group
                FROM decline_flags
                WHERE date >= CURRENT_DATE - INTERVAL '30 days'
            ),
            decline_streak AS (
                SELECT
                    article_id,
                    COUNT(*) FILTER (
                        WHERE is_decline = 1
                            AND stop_group = 0
                    ) AS sales_decline_streak_days
                FROM decline_groups
                GROUP BY article_id
            )
            SELECT
                sales.article_id,
                CASE
                    WHEN day_before_orders_sum = 0 THEN NULL
                    ELSE ROUND(
                        (yesterday_orders_sum - day_before_orders_sum)
                        / day_before_orders_sum,
                        5
                    )
                END AS sales_growth_2_days,
                CASE
                    WHEN previous_week_orders_sum = 0 THEN NULL
                    ELSE ROUND(
                        (last_week_orders_sum - previous_week_orders_sum)
                        / previous_week_orders_sum,
                        5
                    )
                END AS sales_growth_2_weeks,
                COALESCE(decline_streak.sales_decline_streak_days, 0)
                    AS sales_decline_streak_days,
                CASE
                    WHEN day_before_adv_spend = 0 THEN NULL
                    ELSE ROUND(yesterday_adv_spend / day_before_adv_spend, 5)
                END AS adv_spend_dynamics
            FROM sales
            LEFT JOIN decline_streak ON sales.article_id = decline_streak.article_id
            """
        )
        dataframe = self.database_cls.read_sql_to_dataframe(query)
        logger.info(
            "Расчет роста продаж, дней просадки и динамики затрат для ПУ загружен из PostgreSQL: rows=%s",
            len(dataframe.index),
        )
        return dataframe

    def fetch_current_avg_positions(self, articles: list[int]) -> pd.DataFrame:
        """Читает среднюю позицию за последние 6 дней и сортирует под ПУ.

        Бизнес-логика:
        позиции пишутся за шесть завершённых дней в блок `HZ:IE`; отсутствующие
        артикулы остаются пустыми, чтобы не создавать ложные нули в таблице.
        """
        query = text(
            """
            SELECT
                nmid,
                avgposition,
                report_date
            FROM avg_position
            WHERE report_date >= CURRENT_DATE - INTERVAL '6 days'
                AND report_date < CURRENT_DATE
            """
        )
        dataframe = self.database_cls.read_sql_to_dataframe(query)
        if dataframe.empty:
            return pd.DataFrame(index=articles)

        dataframe["nmid"] = dataframe["nmid"].astype(int)
        pivot = dataframe.pivot(
            index="nmid",
            columns="report_date",
            values="avgposition",
        )
        pivot = pivot.reindex(articles).fillna("")
        logger.info("Текущие средние позиции загружены из PostgreSQL: rows=%s", len(pivot.index))
        return pivot

    def fetch_history_avg_positions(self, articles: list[int]) -> dict[int, object]:
        """Читает среднюю позицию за предыдущий период и сортирует под ПУ.

        Бизнес-логика:
        историческая позиция пишется одной колонкой `HY`; пропуски по артикулам
        сохраняются пустыми ячейками, чтобы пользователь видел отсутствие
        наблюдений, а не нулевую позицию.
        """
        rows = self.database_cls.read_sql_to_dict(
            """
            SELECT
                nmid,
                ROUND(AVG(avgposition), 3) AS avg_position_prior
            FROM avg_position
            WHERE report_date < CURRENT_DATE - INTERVAL '6 days'
            GROUP BY nmid
            """
        )
        values = {
            int(row["nmid"]): row["avg_position_prior"]
            for row in rows
            if row.get("nmid") is not None
        }
        ordered = {article: values.get(article, "") for article in articles}
        logger.info("Исторические средние позиции загружены из PostgreSQL: rows=%s", len(values))
        return ordered

    def fetch_disabled_card_articles(self) -> set[int]:
        """Возвращает артикулы, которым нужно выключить РК в дневном ПУ.

        Для каждого артикула используется последний статус карточки.
        При одинаковом времени приоритет имеет запись с большим id.
        """
        rows = self.database_cls.read_sql_to_dict(
            """
            SELECT nm_id
            FROM (
                SELECT DISTINCT ON (nm_id) nm_id, status
                FROM card_status
                WHERE nm_id IS NOT NULL
                ORDER BY nm_id, updated_at DESC NULLS LAST, id DESC
            ) AS latest
            WHERE lower(trim(status)) IN ('closed', 'trashed', 'deleted')
            """
        )
        return {int(row["nm_id"]) for row in rows}

    def fetch_vendor_codes_info(self, articles: list[int] | None = None) -> dict[int, dict[str, object]]:
        """Читает справочные поля артикула для колонок A:D в ПУ.

        Бизнес-логика:
        дневной сценарий поддерживает в ПУ актуальные предмет, личный кабинет и
        wild-код. Если по артикулу нет нового значения, слой записи оставляет
        старое значение из таблицы.
        """
        params: dict[str, int] = {}
        where = ""
        if articles:
            params = {f"article_{index}": article for index, article in enumerate(set(articles))}
            placeholders = ", ".join(f":{name}" for name in params)
            where = f"WHERE a.nm_id IN ({placeholders})"

        rows = self.database_cls.read_sql_to_dict(
            f"""
            SELECT DISTINCT ON (a.nm_id)
                a.nm_id,
                a.local_vendor_code,
                a.account,
                cd.subject_name AS category
            FROM article AS a
            LEFT JOIN card_data AS cd ON a.nm_id = cd.article_id
            {where}
            """,
            params=params,
        )
        result = {
            int(row["nm_id"]): {
                "local_vendor_code": row.get("local_vendor_code"),
                "account": row.get("account"),
                "category": row.get("category"),
            }
            for row in rows
            if row.get("nm_id") is not None
        }
        logger.info("Справочник артикулов для ПУ загружен из PostgreSQL: rows=%s", len(result))
        return result

    def fetch_sopost_orders(self) -> pd.DataFrame:
        """Читает заказы за последние 31 день для листа Сопост.

        Бизнес-логика:
        UNIT использует лист Сопост как оперативную витрину по wild-кодам.
        Текущий день исключается, вчерашний день добавляется пустым нулевым
        столбцом при отсутствии данных, как в legacy-сценарии.
        """
        query = text(
            """
            SELECT
                fd.date,
                a.local_vendor_code,
                SUM(fd.order_count) AS orders_count
            FROM funnel_daily AS fd
            LEFT JOIN article AS a ON fd.nm_id = a.nm_id
            WHERE fd.date > NOW() - INTERVAL '31 days'
                AND fd.date < CURRENT_DATE
                AND a.local_vendor_code LIKE 'wild%'
            GROUP BY fd.date, a.local_vendor_code
            ORDER BY fd.date DESC
            """
        )
        dataframe = self.database_cls.read_sql_to_dataframe(query)
        if dataframe.empty:
            return pd.DataFrame(columns=["local_vendor_code"])

        pivot = dataframe.pivot(
            index="local_vendor_code",
            columns="date",
            values="orders_count",
        )
        yesterday = date.today() - timedelta(days=1)
        if yesterday not in pivot.columns:
            pivot[yesterday] = 0
        pivot = pivot.reindex(sorted(pivot.columns, reverse=True), axis=1).fillna(0)
        result = pivot.reset_index()
        logger.info("Заказы для листа Сопост загружены из PostgreSQL: rows=%s", len(result.index))
        return result
