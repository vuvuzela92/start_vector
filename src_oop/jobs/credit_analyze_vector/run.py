"""Точка входа задачи кредитного анализа Вектор."""

from __future__ import annotations

from src_oop.jobs.credit_analyze_vector.service import CreditAnalyzeVectorService


def update_credit_data_vector() -> int:
    """Запускает полный сценарий: кредитные удержания из БД в Google Sheets.

    Сохраняет прежнее имя CLI-задачи и публикует данные по кредитам,
    процентам и комиссиям для управленческого анализа Вектор.
    """
    return CreditAnalyzeVectorService().run()
