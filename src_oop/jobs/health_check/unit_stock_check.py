from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from collections.abc import Mapping

import aiohttp

from src_oop.core.database import Database
from src_oop.core.utils_general import load_api_tokens
from src_oop.jobs.fbs_stocks.client import WBFBSStocksClient
from src_oop.jobs.fbs_stocks.repository import FBSStocksRepository
from src_oop.jobs.health_check.models import UnitLowStockItem

logger = logging.getLogger(__name__)


async def find_unit_wb_stock_mismatches(
    rows: list[UnitLowStockItem],
    *,
    repository: FBSStocksRepository | None = None,
    wb_client: WBFBSStocksClient | None = None,
    tokens_loader=load_api_tokens,
    concurrency: int = 3,
) -> list[UnitLowStockItem]:
    """Находит расхождения, когда UNIT показывает минимум, а фактический WB ещё ниже.

    Бизнес-правило: проверяются заполненные строки UNIT, где `ФБС` должен быть
    не ниже `Минимальный остаток`. Нарушением считается либо низкое значение
    `ФБС` в таблице, либо значение `ФБС` не ниже минимума при фактической сумме
    WB ниже него. `NotFound` исключает товар только при ответе на всех активных
    складах аккаунта. Строки без `chrtId` в PostgreSQL пропускаются отдельно,
    чтобы один несопоставленный товар не отменял проверку остальных.
    """
    if not rows:
        return []

    resolved_repository = repository or FBSStocksRepository()
    resolved_client = wb_client or WBFBSStocksClient()
    normalized_accounts = {resolved_repository.normalize_account(row.account) for row in rows}
    article_ids = sorted({int(row.article) for row in rows})
    chrt_ids_by_account_article = _fetch_chrt_ids_by_account_article(
        article_ids=article_ids,
        accounts=sorted(normalized_accounts),
    )

    rows_with_chrt_id: list[UnitLowStockItem] = []
    rows_without_chrt_id: list[UnitLowStockItem] = []
    for row in rows:
        normalized_account = resolved_repository.normalize_account(row.account)
        if chrt_ids_by_account_article.get((normalized_account, int(row.article))) is None:
            rows_without_chrt_id.append(row)
        else:
            rows_with_chrt_id.append(row)
    if rows_without_chrt_id:
        logger.warning(
            "Строки UNIT без соответствующего chrtId пропущены; проверка остальных товаров продолжается | rows=%s | examples=%s",
            len(rows_without_chrt_id),
            [
                f"{row.account}:{row.article}"
                for row in rows_without_chrt_id[:5]
            ],
        )
    rows = rows_with_chrt_id
    if not rows:
        logger.warning(
            "Сверка UNIT с WB завершена без WB-запросов: для подходящих строк не найден chrtId."
        )
        return []

    normalized_accounts = {resolved_repository.normalize_account(row.account) for row in rows}
    warehouses = resolved_repository.fetch_fbs_warehouses()
    loaded_tokens = tokens_loader()
    if not isinstance(loaded_tokens, Mapping):
        raise TypeError("Загрузчик токенов WB должен вернуть сопоставление аккаунтов и токенов.")
    tokens_by_account = {
        resolved_repository.normalize_account(account): token.strip()
        for account, token in loaded_tokens.items()
        if isinstance(account, str) and isinstance(token, str) and token.strip()
    }

    chrt_ids_by_account: dict[str, set[int]] = defaultdict(set)
    for row in rows:
        normalized_account = resolved_repository.normalize_account(row.account)
        chrt_id = chrt_ids_by_account_article.get((normalized_account, int(row.article)))
        if chrt_id is None:
            continue
        chrt_ids_by_account[normalized_account].add(chrt_id)

    warehouses_by_account: dict[str, list[int]] = defaultdict(list)
    for (normalized_account, _), wb_warehouse_id in warehouses.items():
        if normalized_account in normalized_accounts:
            warehouses_by_account[normalized_account].append(wb_warehouse_id)

    requests: list[tuple[str, str, int, list[int]]] = []
    for account in normalized_accounts:
        if account not in chrt_ids_by_account:
            raise ValueError(f"Не найдены chrtId товаров UNIT в PostgreSQL | account={account}")
        if account not in tokens_by_account:
            raise ValueError(f"Не найден токен WB для аккаунта UNIT | account={account}")
        active_warehouses = sorted(set(warehouses_by_account.get(account, [])))
        if not active_warehouses:
            raise ValueError(f"Не найдены активные FBS-склады аккаунта UNIT | account={account}")
        requests.extend(
            (
                account,
                tokens_by_account[account],
                warehouse_id,
                sorted(chrt_ids_by_account[account]),
            )
            for warehouse_id in active_warehouses
        )

    semaphore = asyncio.Semaphore(max(concurrency, 1))
    async with aiohttp.ClientSession() as session:
        async def fetch_one(
            account: str,
            token: str,
            warehouse_id: int,
            chrt_ids: list[int],
        ):
            """Ограничивает параллельность чтения WB для одного активного склада."""
            async with semaphore:
                return await resolved_client.fetch_stocks(
                    session=session,
                    account=account,
                    token=token,
                    wb_warehouse_id=warehouse_id,
                    chrt_ids=chrt_ids,
                )

        results = await asyncio.gather(
            *(fetch_one(*request) for request in requests),
            return_exceptions=True,
        )

    stock_totals: dict[tuple[str, int], int] = defaultdict(int)
    not_found_by_warehouse: dict[str, dict[int, set[int]]] = defaultdict(dict)
    failed_accounts: set[str] = set()
    for request, result in zip(requests, results, strict=True):
        account, _, warehouse_id, _ = request
        if isinstance(result, Exception):
            failed_accounts.add(account)
            logger.error(
                "Не удалось прочитать остатки WB на активном складе; товары аккаунта не оцениваются | account=%s | warehouse_id=%s | error_type=%s",
                account,
                warehouse_id,
                type(result).__name__,
            )
            continue
        not_found_by_warehouse[account][warehouse_id] = set(result.not_found_chrt_ids)
        for chrt_id, amount in result.stocks_by_chrt_id.items():
            stock_totals[(account, chrt_id)] += amount

    if failed_accounts:
        accounts = ", ".join(sorted(failed_accounts))
        raise RuntimeError(f"Не удалось полностью проверить остатки WB по аккаунтам: {accounts}")

    mismatches: list[UnitLowStockItem] = []
    for row in rows:
        account = resolved_repository.normalize_account(row.account)
        chrt_id = chrt_ids_by_account_article.get((account, int(row.article)))
        if chrt_id is None:
            continue
        active_warehouses = set(warehouses_by_account[account])
        if active_warehouses and all(
            chrt_id in not_found_by_warehouse[account].get(warehouse_id, set())
            for warehouse_id in active_warehouses
        ):
            logger.info(
                "Товар пропущен при сверке остатков: WB вернул NotFound на всех активных складах | account=%s | article_id=%s",
                account,
                row.article,
            )
            continue

        wb_total = stock_totals[(account, chrt_id)]
        if (
            row.sheet_stock < row.minimum_stock
            or wb_total < row.minimum_stock
        ):
            mismatches.append(row)

    logger.info(
        "Сверка UNIT с суммарными остатками WB завершена | checked_rows=%s | mismatches=%s",
        len(rows),
        len(mismatches),
    )
    return mismatches


def _fetch_chrt_ids_by_account_article(
    article_ids: list[int],
    accounts: list[str],
) -> dict[tuple[str, int], int]:
    """Связывает размер WB с артикулом именно в том ЛК, который указан в UNIT."""
    rows = Database.read_sql_to_dict(
        """
        SELECT a.account, c.article_id, MAX(c.chrt_id) AS chrt_id
        FROM card_data AS c
        JOIN article AS a ON a.nm_id = c.article_id
        WHERE c.article_id = ANY(:article_ids)
          AND lower(trim(a.account)) = ANY(:accounts)
          AND c.chrt_id IS NOT NULL
        GROUP BY a.account, c.article_id
        """,
        params={"article_ids": article_ids, "accounts": accounts},
    )
    return {
        (str(row["account"]).strip().casefold(), int(row["article_id"])): int(row["chrt_id"])
        for row in rows
        if row.get("account") and row.get("article_id") is not None and row.get("chrt_id") is not None
    }
