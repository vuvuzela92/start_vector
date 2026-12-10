"""Чтение кредитных удержаний WB для управленческой таблицы Вектор."""

from __future__ import annotations

import pandas as pd
from sqlalchemy import text

from src_oop.core.database import Database


class CreditAnalyzeVectorRepository:
    """Получает из финансовых отчетов удержания по кредитам и займам."""

    def __init__(self, database_cls: type[Database] = Database) -> None:
        """Принимает общий доступ к БД для чтения кредитных операций WB."""
        self._database_cls = database_cls

    def fetch_dataframe(self) -> pd.DataFrame:
        """Читает кредиты с 2025 года по прежним фильтрам и группировке.

        В выгрузку входят только ненулевые удержания с номером документа
        в названии основания; категории долга, процентов и комиссий не меняются.
        """
        query = text("""
            SELECT
                f.account,
                f.realizationreport_id,
                f.create_dt,
                f.bonus_type_name,
                substring(f.bonus_type_name FROM '([0-9]{10,})') AS doc_number,
                SUM(CASE WHEN f.bonus_type_name ILIKE '%основного долга%'
                    THEN f.deduction ELSE 0 END) AS credit_body,
                SUM(CASE WHEN f.bonus_type_name ILIKE '%оплаты процентов%'
                    THEN f.deduction ELSE 0 END) AS credit_percent,
                SUM(CASE WHEN f.bonus_type_name ILIKE '%комисс%'
                    THEN f.deduction ELSE 0 END) AS comission,
                f.date_from,
                f.date_to
            FROM fin_reports_full f
            WHERE f.create_dt >= '2025-01-01'
              AND f.deduction != 0
              AND f.bonus_type_name ILIKE ANY (
                  array['%заём%', '%займ%', '%кредит%', '%комисс%']
              )
            GROUP BY
                f.account,
                f.realizationreport_id,
                f.create_dt,
                f.date_from,
                f.date_to,
                f.bonus_type_name
            HAVING substring(f.bonus_type_name FROM '([0-9]{10,})') IS NOT NULL
        """)
        return self._database_cls.read_sql_to_dataframe(query)
