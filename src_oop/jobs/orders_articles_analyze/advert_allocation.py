"""Общий SQL расчёт рекламных показателей и распределения списаний по артикулам."""

from sqlalchemy import text
from sqlalchemy.sql.elements import TextClause


def build_advert_statistics_query(days_ago: int, days_to: int) -> TextClause:
    """Распределяет дневные списания РК по долям расходов артикулов для анализа продаж.

    Суммы и бонусы распределяются независимо с точностью до копейки. Если
    статистический расход всей кампании равен нулю, доли артикулов равны.
    Последний артикул получает остаток округления, поэтому сумма по всем
    артикулам совпадает с исходным списанием кампании за день.
    """
    if days_ago < days_to or days_to < 0:
        raise ValueError("Период рекламной статистики задан некорректно.")

    return text("""
        WITH spend_agg AS (
            SELECT advert_id, date,
                   ROUND(SUM(upd_sum)::numeric, 2) AS adv_spend,
                   ROUND(SUM(upd_sum) FILTER (
                       WHERE payment_type IN ('Бонусы', 'Кэшбэк')
                   )::numeric, 2) AS bonuses
            FROM advert_spend
            WHERE date BETWEEN CURRENT_DATE - :days_ago
                           AND CURRENT_DATE - :days_to
            GROUP BY advert_id, date
        ),
        article_stat AS (
            SELECT campaign_id, date, article_id,
                   SUM(clicks) AS clicks,
                   SUM("views") AS views,
                   AVG(cpc) AS cpc,
                   AVG(cpm) AS cpm,
                   GREATEST(COALESCE(SUM("sum"), 0), 0) AS weight
            FROM advert_stat
            WHERE date BETWEEN CURRENT_DATE - :days_ago
                           AND CURRENT_DATE - :days_to
            GROUP BY campaign_id, date, article_id
        ),
        weighted AS (
            SELECT article_stat.*,
                   SUM(weight) OVER campaign_day AS total_weight,
                   COUNT(*) OVER campaign_day AS article_count,
                   ROW_NUMBER() OVER (
                       PARTITION BY campaign_id, date ORDER BY article_id
                   ) AS article_number
            FROM article_stat
            WINDOW campaign_day AS (PARTITION BY campaign_id, date)
        ),
        rounded AS (
            SELECT weighted.*, spend_agg.adv_spend, spend_agg.bonuses,
                   ROUND(spend_agg.adv_spend * (
                       CASE WHEN total_weight > 0
                            THEN weight / total_weight
                            ELSE 1::numeric / article_count END
                   ), 2) AS spend_part,
                   ROUND(spend_agg.bonuses * (
                       CASE WHEN total_weight > 0
                            THEN weight / total_weight
                            ELSE 1::numeric / article_count END
                   ), 2) AS bonus_part
            FROM weighted
            LEFT JOIN spend_agg
                ON spend_agg.advert_id = weighted.campaign_id
               AND spend_agg.date = weighted.date
        ),
        allocated AS (
            SELECT rounded.*,
                   CASE WHEN article_number = article_count
                        THEN adv_spend - SUM(
                            CASE WHEN article_number < article_count
                                 THEN spend_part ELSE 0 END
                        ) OVER (PARTITION BY campaign_id, date)
                        ELSE spend_part END AS allocated_spend,
                   CASE WHEN article_number = article_count
                        THEN bonuses - SUM(
                            CASE WHEN article_number < article_count
                                 THEN bonus_part ELSE 0 END
                        ) OVER (PARTITION BY campaign_id, date)
                        ELSE bonus_part END AS allocated_bonuses
            FROM rounded
        )
        SELECT article_id, date,
               SUM(clicks) AS clicks,
               SUM(views) AS views,
               ROUND(SUM(clicks)::numeric / NULLIF(SUM(views), 0) * 100, 2) AS ctr,
               ROUND(AVG(cpc)::numeric, 2) AS cpc,
               ROUND(AVG(cpm)::numeric, 2) AS cpm,
               SUM(allocated_spend) AS adv_spend,
               SUM(allocated_bonuses) AS bonuses
        FROM allocated
        GROUP BY article_id, date
    """).bindparams(days_ago=days_ago, days_to=days_to)
