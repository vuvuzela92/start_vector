from __future__ import annotations

import asyncio
import logging

from src_oop.jobs.bitrix_chat_control.config import BitrixChatControlSettings
from src_oop.jobs.bitrix_chat_control.rest_client import (
    BitrixRESTReadonlyError,
    ReadonlyBitrixRESTClient,
)
from src_oop.core.telegram.notifier import TelegramNotifier
from src_oop.jobs.health_check.models import HealthStatus
from src_oop.jobs.health_check.repository import GoogleSheetsHealthCheckRepository
from src_oop.jobs.health_check.service import (
    HealthCheckService,
    format_health_check_alert,
    format_unit_stock_mismatch_messages,
)
from src_oop.jobs.health_check.unit_stock_check import find_unit_wb_stock_mismatches
from src_oop.jobs.wb_stock_control.config import StockControlSettings

logger = logging.getLogger(__name__)


async def health_check_run_async() -> None:
    """Проверяет ежедневные выгрузки и сверяет остатки UNIT с WB.

    Бизнес-сценарий: контролирует свежесть критичных выгрузок, затем для строк
    UNIT с заполненными остатком и минимумом проверяет суммарный остаток на
    активных складах WB. Расхождения отправляются в Bitrix24; ошибки источников
    и проблемы регулярных выгрузок передаются в сервисные Telegram-чаты.
    """
    report = HealthCheckService().run()
    unit_check_error: str | None = None
    try:
        unit_rows = GoogleSheetsHealthCheckRepository().read_unit_stock_rows()
        unit_items = await find_unit_wb_stock_mismatches(unit_rows)
        bitrix_messages = format_unit_stock_mismatch_messages(unit_items)
        if bitrix_messages:
            settings = BitrixChatControlSettings.from_env()
            dialog_id = StockControlSettings.from_env().bitrix_dialog_id
            if not dialog_id:
                raise ValueError("Не задан WB_STOCK_CONTROL_BITRIX_DIALOG_ID для отправки в Bitrix24.")
            bitrix_client = ReadonlyBitrixRESTClient(settings)
            for bitrix_message in bitrix_messages:
                await bitrix_client.send_chat_message(dialog_id, bitrix_message)
            logger.info(
                "Уведомления о расхождении остатков UNIT и WB отправлены в Bitrix24 | rows=%s | messages=%s",
                len(unit_items),
                len(bitrix_messages),
            )
        else:
            logger.info("Проверка UNIT не обнаружила расхождений с остатками WB.")
    except BitrixRESTReadonlyError as error:
        unit_check_error = type(error).__name__
        # Ответ REST может включать произвольное описание или тело; оставляем
        # безопасную диагностическую часть до этих полей.
        safe_reason = str(error).split(" | description=", 1)[0].split(" | body=", 1)[0]
        logger.error(
            "Не удалось отправить уведомление о расхождении остатков в Bitrix24; health-check продолжает отправку общего отчёта | причина=%s",
            safe_reason,
        )
    except ValueError as error:
        unit_check_error = type(error).__name__
        logger.error(
            "Сверка остатков UNIT с WB не завершилась; health-check продолжает отправку общего отчёта | error_type=%s | причина=%s",
            unit_check_error,
            str(error),
        )
    except Exception as error:
        unit_check_error = type(error).__name__
        logger.error(
            "Сверка остатков UNIT с WB не завершилась; health-check продолжает отправку общего отчёта | error_type=%s",
            unit_check_error,
        )

    if report.status == HealthStatus.OK and unit_check_error is None:
        logger.info("Health-check ежедневных выгрузок прошёл без отклонений.")
        return

    message = format_health_check_alert(report)
    if unit_check_error:
        message += (
            "\n- Сверка остатков UNIT с WB завершилась ошибкой; "
            "список расхождений в Bitrix24 не отправлен."
        )
    sent_count = await TelegramNotifier().send_to_service_chats(message)
    logger.warning(
        "Health-check обнаружил отклонения и отправил Telegram-уведомления | status=%s | sent_count=%s",
        report.status,
        sent_count,
    )


def health_check_run() -> None:
    """Синхронный entrypoint для запуска health-check ежедневных выгрузок из реестра задач."""
    asyncio.run(health_check_run_async())

