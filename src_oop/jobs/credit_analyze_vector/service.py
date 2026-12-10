"""Публикация кредитных удержаний в управленческой Google-таблице."""

from __future__ import annotations

import logging
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pandas as pd
from gspread_dataframe import set_with_dataframe

from src.core.google_sheets_scheme import credit_analyze_vector_table
from src.core.utils_gspread import safe_open_spreadsheet
from src_oop.jobs.credit_analyze_vector.repository import CreditAnalyzeVectorRepository

logger = logging.getLogger(__name__)


class CreditAnalyzeVectorService:
    """Обновляет кредитную витрину Вектор из финансовых отчетов WB."""

    def __init__(self, repository: CreditAnalyzeVectorRepository | None = None) -> None:
        """Подключает источник данных для управленческого анализа кредитов."""
        self._repository = repository or CreditAnalyzeVectorRepository()

    def _correct_wb_credit_document(self, dataframe: pd.DataFrame) -> pd.DataFrame:
        """Исправляет признанную WB ошибку распределения кредитных удержаний.

        Только в отчете 910270770 часть долга и процентов относится к кредиту
        2025120800168, хотя WB пометил ее как 2026042400257. При изменении
        исходных сумм или появлении правильных строк останавливает выгрузку,
        чтобы не создать двойной учет. Данные в PostgreSQL не меняются.
        """
        report_id = 910270770
        source_doc = "2026042400257"
        target_doc = "2025120800168"
        expected = {
            "credit_body": (Decimal("596413.73"), Decimal("320081.55")),
            "credit_percent": (Decimal("101125.44"), Decimal("12353.07")),
        }
        result = dataframe.copy()
        report_mask = (
            pd.to_numeric(result["realizationreport_id"], errors="coerce")
            == report_id
        ) & result["account"].astype(str).str.strip().str.casefold().eq("вектор")
        if not report_mask.any():
            raise ValueError("Не найден отчет 910270770 для корректировки кредита Вектор")
        if (report_mask & result["doc_number"].astype(str).eq(target_doc)).any():
            raise ValueError("В отчете 910270770 уже есть документ 2025120800168")

        added_rows = []
        for column, (original, transfer) in expected.items():
            source_mask = report_mask & result["doc_number"].astype(str).eq(source_doc)
            source_mask &= pd.to_numeric(result[column], errors="coerce").fillna(0).ne(0)
            if source_mask.sum() != 1:
                raise ValueError(
                    f"Неверное количество строк {column} для отчета 910270770"
                )
            index = result.index[source_mask][0]
            current = Decimal(str(result.at[index, column]))
            if current != original:
                raise ValueError(
                    f"Сумма {column} отчета 910270770 изменилась: корректировка остановлена"
                )
            row = result.loc[index].copy()
            row["doc_number"] = target_doc
            row["bonus_type_name"] = str(row["bonus_type_name"]).replace(
                f"{source_doc} от 2026-04-24",
                f"{target_doc} от 2025-12-08",
            )
            if target_doc not in row["bonus_type_name"]:
                raise ValueError("Не удалось исправить основание кредитного удержания")
            row[column] = float(transfer)
            result.at[index, column] = float(original - transfer)
            added_rows.append(row)

        logger.info(
            "Исправлено распределение кредитных удержаний WB для отчета 910270770: добавлены строки=%s",
            len(added_rows),
        )
        return pd.concat([result, pd.DataFrame(added_rows)], ignore_index=True)

    def _correct_start_credit_amounts(self, dataframe: pd.DataFrame) -> pd.DataFrame:
        """Исправляет распределение долга и процентов в отчете Старт 705977508.

        WB отнес 526,21 рубля к процентам вместо основного долга по кредиту
        2025081901122. Корректировка действует только в Google-выгрузке и
        требует точного совпадения исходных сумм, чтобы избежать двойного учета.
        """
        result = dataframe.copy()
        report_mask = (
            pd.to_numeric(result["realizationreport_id"], errors="coerce")
            == 705977508
        ) & result["account"].astype(str).str.strip().str.casefold().eq("старт")
        report_mask &= result["doc_number"].astype(str).eq("2025081901122")
        expected = {
            "credit_body": (Decimal("215705.88"), Decimal("216232.09")),
            "credit_percent": (Decimal("51601.97"), Decimal("51075.76")),
        }
        for column, (original, corrected) in expected.items():
            row_mask = report_mask & pd.to_numeric(
                result[column], errors="coerce"
            ).fillna(0).ne(0)
            if row_mask.sum() != 1:
                raise ValueError(
                    f"Неверное количество строк {column} для отчета 705977508"
                )
            index = result.index[row_mask][0]
            if Decimal(str(result.at[index, column])) != original:
                raise ValueError(
                    f"Сумма {column} отчета 705977508 изменилась: корректировка остановлена"
                )
            result.at[index, column] = float(corrected)
        logger.info(
            "Исправлено распределение долга и процентов по кредиту Старт в отчете 705977508"
        )
        return result

    def run(self) -> int:
        """Читает удержания и записывает их в прежний лист Google Sheets.

        Запись сохраняет порядок исходных колонок и добавляет последней
        ``updated_at`` со временем Москвы. Ошибки чтения БД или записи листа
        прерывают job, чтобы CLI не сообщил ложный успех.
        """
        dataframe = self._repository.fetch_dataframe()
        dataframe_to_write = self._correct_wb_credit_document(dataframe)
        dataframe_to_write = self._correct_start_credit_amounts(dataframe_to_write)
        dataframe_to_write = dataframe_to_write.drop(
            columns="updated_at", errors="ignore"
        )
        dataframe_to_write["updated_at"] = datetime.now(
            ZoneInfo("Europe/Moscow")
        ).strftime("%Y-%m-%d %H:%M:%S")
        spreadsheet = safe_open_spreadsheet(credit_analyze_vector_table["title"])
        worksheet = spreadsheet.worksheet(
            credit_analyze_vector_table["sheet_credit_analyze_vector"]
        )
        set_with_dataframe(worksheet, dataframe_to_write)
        logger.info(
            "Кредитные удержания Вектор выгружены в Google Sheets: строк=%s",
            len(dataframe_to_write.index),
        )
        return len(dataframe_to_write.index)
