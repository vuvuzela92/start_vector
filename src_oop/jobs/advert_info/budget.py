import asyncio
import logging

import aiohttp
from sqlalchemy import BigInteger, DateTime, String

from src_oop.core.database import Database
from src_oop.jobs.advert_info.client import BudgetResult
from src_oop.jobs.advert_info.config import MAX_CONCURRENT_ACCOUNTS
from src_oop.jobs.advert_info.service import AdvertInfoService
from src_oop.jobs.advert_info.budget_sheet import publish_budgets

logger = logging.getLogger(__name__)


async def advert_budget_async(account: str | None = None, *, second_sheet: bool = False) -> None:
    """Запрашивает кампании WB в статусах 4, 9 и 11 и сохраняет остатки по кабинетам.

    При неполном ответе только пропущенные ID сохраняют предыдущие значения и даты.
    Пропуск ID вызывает предупреждение. При сбое пачки сохраняются успешные строки,
    но запуск завершается ошибкой и не публикует неполный отчёт.
    Только полный запуск публикует сводку по артикулам в Google Sheets.
    По явному запросу отчёт публикуется во вторую вкладку вместо исходной.
    """
    service = AdvertInfoService()
    tokens = service.resolve_tokens(account)
    if not tokens:
        raise RuntimeError("Нет кабинетов WB для проверки рекламного бюджета.")
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_ACCOUNTS)
    async with aiohttp.ClientSession() as session:
        async def fetch(name: str, token: str) -> BudgetResult:
            """Ограничивает число одновременных проверок бюджета разных кабинетов."""
            async with semaphore:
                return await service.client.fetch_budgets(session, name, token)

        results = await asyncio.gather(
            *(fetch(name, token) for name, token in tokens.items()),
            return_exceptions=True,
        )

    rows = []
    failed = []
    for name, result in zip(tokens, results, strict=True):
        if isinstance(result, BaseException):
            if not isinstance(result, Exception):
                raise result
            failed.append(name)
            logger.error(
                "Бюджет WB для %s не обновлён, продолжаем другие кабинеты | %s",
                name, type(result).__name__,
            )
            continue
        for campaign_id in result.missing_ids:
            logger.warning(
                "WB не вернул бюджет, пропускаем кампанию и продолжаем проверку | "
                "account=%s | campaign_id=%s",
                name, campaign_id,
            )
        logger.info("Проверены бюджеты WB | account=%s | кампаний=%s", name, len(result.rows))
        rows.extend(result.rows)
        if result.failed_ids:
            failed.append(name)

    if rows or len(failed) < len(tokens):
        Database.sync_data_to_postgres(
            table_name="advert_campaigns_budget",
            data=rows,
            schema_definition={
                "account": String,
                "campaign_id": BigInteger,
                "total": BigInteger,
                "currency": String,
                "checked_at": DateTime(timezone=True),
            },
            unique_keys=("account", "campaign_id"),
        )
    if failed:
        raise RuntimeError(f"Бюджеты WB проверены не полностью для кабинетов {failed}.")
    if account is None:
        publish_budgets(dict(zip(tokens, results, strict=True)), second_sheet=second_sheet)


def advert_budget(account: str | None = None, *, second_sheet: bool = False) -> None:
    """Обновляет бюджеты WB в БД и публикует полный отчёт в выбранную вкладку."""
    asyncio.run(advert_budget_async(account, second_sheet=second_sheet))
