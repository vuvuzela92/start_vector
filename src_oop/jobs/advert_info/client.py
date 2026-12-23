from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from itertools import batched

import aiohttp

from src_oop.jobs.advert_info.config import (
    ADVERTS_URL,
    BUDGET_STATUSES,
    BUDGET_URL,
    CAMPAIGN_STATUSES,
    MAX_RETRIES,
    REQUEST_TIMEOUT_SECONDS,
    RETRY_BASE_SLEEP_SECONDS,
    RETRY_MAX_SLEEP_SECONDS,
)

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class BudgetResult:
    """Разделяет подтверждённые остатки и кампании без ответа WB."""

    rows: list[dict]
    missing_ids: list[int]
    campaigns: list[dict] = field(default_factory=list)
    failed_ids: list[int] = field(default_factory=list)


@dataclass(slots=True)
class AdvertInfoFetchResult:
    account: str
    payload: dict
    retries_used: int = 0


class WBAdvertInfoClient:
    """Клиент WB API для получения данных о рекламных кампаниях."""

    def __init__(
        self,
        request_timeout_seconds: int = REQUEST_TIMEOUT_SECONDS,
        max_retries: int = MAX_RETRIES,
        retry_base_sleep_seconds: int = RETRY_BASE_SLEEP_SECONDS,
        retry_max_sleep_seconds: int = RETRY_MAX_SLEEP_SECONDS,
    ) -> None:
        self.request_timeout_seconds = request_timeout_seconds
        self.max_retries = max_retries
        self.retry_base_sleep_seconds = retry_base_sleep_seconds
        self.retry_max_sleep_seconds = retry_max_sleep_seconds

    async def fetch_account_campaigns(
        self,
        session: aiohttp.ClientSession,
        account: str,
        token: str,
        statuses: tuple[int, ...] = CAMPAIGN_STATUSES,
    ) -> AdvertInfoFetchResult:
        """Получает полный список кампаний кабинета, исключая запись неполных страниц."""
        params = {"statuses": ",".join(map(str, statuses))}
        adverts = []
        seen = set()
        retries = 0
        while True:
            page, used = await self._request(
                session, account, token, ADVERTS_URL, params=params
            )
            retries += used
            for advert in page["adverts"]:
                if type(advert.get("advertId")) is not int or advert.get("status") not in statuses:
                    raise ValueError("WB вернул некорректный ID или статус кампании.")
                adverts.append(advert)
            cursor = page.get("next")
            if cursor == "":
                return AdvertInfoFetchResult(
                    account, {"account": account, "adverts": adverts}, retries
                )
            if not isinstance(cursor, str) or cursor in seen:
                raise ValueError("WB не вернул корректный курсор следующей страницы.")
            seen.add(cursor)
            params["next"] = cursor
            await asyncio.sleep(0.2)

    async def fetch_budgets(
        self, session: aiohttp.ClientSession, account: str, token: str
    ) -> BudgetResult:
        """Проверяет бюджеты статусов 4, 9 и 11 по 50 ID, отличая пропуск от нуля."""
        result = await self.fetch_account_campaigns(session, account, token, BUDGET_STATUSES)
        ids = dict.fromkeys(item["advertId"] for item in result.payload["adverts"])
        rows = []
        missing_ids: list[int] = []
        failed_ids: list[int] = []
        for index, batch in enumerate(batched(ids, 50)):
            if index:
                # Интервал WB между проверками бюджета одного кабинета.
                await asyncio.sleep(3)
            adverts = await self._budget_batch(session, account, token, batch, failed_ids)
            checked_at = datetime.now(UTC)
            pending = set(batch)
            for item in adverts:
                campaign_id = item.get("advertId")
                total = item.get("total")
                currency = item.get("currency")
                if (
                    type(campaign_id) is not int or campaign_id not in pending
                    or type(total) is not int or not isinstance(currency, str)
                    or not currency.strip()
                ):
                    failed_ids.extend(pending)
                    logger.warning("Некорректные данные бюджета WB; продолжаем | account=%s", account)
                    break
                pending.remove(campaign_id)
                rows.append({
                    "account": account, "campaign_id": campaign_id,
                    "total": total, "currency": currency, "checked_at": checked_at,
                })
            missing_ids.extend(sorted(pending))
            if (index + 1) % 10 == 0:
                logger.info(
                    "Проверка бюджетов WB продолжается | account=%s | "
                    "проверено=%s из %s | пропущено=%s",
                    account, len(rows) + len(missing_ids), len(ids), len(missing_ids),
                )
        return BudgetResult(rows, missing_ids, result.payload["adverts"], sorted(set(failed_ids)))

    async def _budget_batch(
        self, session: aiohttp.ClientSession, account: str, token: str, ids: tuple[int, ...],
        failed_ids: list[int],
    ) -> list[dict]:
        """Изолирует недоступные кампании, чтобы WB вернул остатки остальных ID пакета.

        Если WB не назвал ID, делим пакет до одиночной кампании. Каждый повтор
        соблюдает интервал бюджета кабинета. Пропуски учитываются в исходном пакете.
        Отказ части не отменяет бюджеты, полученные для других частей и пачек.
        """
        try:
            payload, _ = await self._request(
                session, account, token, BUDGET_URL, body={"advertIds": list(ids)}
            )
        except RuntimeError:
            failed_ids.extend(ids)
            logger.warning(
                "Сбой запроса бюджетов WB; продолжаем | account=%s | кампаний=%s",
                account, len(ids),
            )
            return []
        if "adverts" in payload:
            return payload["adverts"]

        missing = payload["unavailable_ids"]
        if missing:
            parts = [tuple(i for i in ids if i not in missing)]
        elif len(ids) == 1:
            return []
        else:
            middle = len(ids) // 2
            parts = [ids[:middle], ids[middle:]]
        adverts = []
        for part in parts:
            if part:
                await asyncio.sleep(3)
                adverts.extend(await self._budget_batch(session, account, token, part, failed_ids))
        return adverts

    async def _request(
        self, session: aiohttp.ClientSession, account: str, token: str, url: str,
        *, params: dict[str, str] | None = None, body: dict | None = None,
    ) -> tuple[dict, int]:
        """Повторяет чтение рекламы при таймауте, 429 и сбоях WB без вывода секретов."""
        reason = "исчерпан лимит попыток"
        for attempt in range(1, self.max_retries + 1):
            delay = min(self.retry_base_sleep_seconds * attempt, self.retry_max_sleep_seconds)
            try:
                async with session.request(
                    "POST" if body is not None else "GET", url,
                    headers={"Authorization": token}, params=params, json=body,
                    timeout=aiohttp.ClientTimeout(total=self.request_timeout_seconds),
                    allow_redirects=False,
                ) as response:
                    status = response.status
                    if status == 200:
                        data = await response.json(content_type=None)
                        if isinstance(data, dict) and isinstance(data.get("adverts"), list):
                            return data, attempt - 1
                        raise ValueError("Некорректная структура ответа WB.")
                    reason = f"HTTP {status}"
                    if url == BUDGET_URL and body and status in (400, 404):
                        error = await response.json(content_type=None)
                        detail = str(error.get("detail", "")).lower() if isinstance(error, dict) else ""
                        if "advert not found" in detail:
                            # Доверяем только ID из текущего запроса, тело ошибки не логируем.
                            numbers = set(re.findall(r"\b\d+\b", detail))
                            missing = {i for i in body["advertIds"] if str(i) in numbers}
                            return {"unavailable_ids": missing}, attempt - 1
                    if status != 429 and not 500 <= status < 600:
                        break
                    retry = response.headers.get("Retry-After") or response.headers.get(
                        "X-Ratelimit-Retry", ""
                    )
                    if retry.isdecimal():
                        delay = max(delay, int(retry))
            except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
                reason = type(exc).__name__
            if attempt < self.max_retries:
                logger.warning(
                    "Повтор запроса рекламы WB через %s с | %s %s %s",
                    delay, account, url, reason,
                )
                await asyncio.sleep(delay)
        logger.error("Запрос рекламы WB прерван | %s %s %s", account, url, reason)
        raise RuntimeError(f"Не удалось получить данные рекламы WB для {account} ({reason}).")
