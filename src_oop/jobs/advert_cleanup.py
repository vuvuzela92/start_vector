"""Проверяет закрытые карточки и прекращает рекламу одного SKU."""

from __future__ import annotations

import asyncio
import logging
import os
import time
from datetime import datetime, timezone
from uuid import uuid4

import aiohttp
from sqlalchemy import BigInteger, Column, DateTime, Index, MetaData, String, Table, Text, text
from sqlalchemy.exc import OperationalError

from src_oop.core.database import Database
from src_oop.core.utils_general import load_api_tokens
from src_oop.jobs.bitrix_chat_control.rest_client import ReadonlyBitrixRESTClient

logger = logging.getLogger(__name__)
BLOCKED = frozenset({"closed", "trashed", "deleted"})
LIST_URL = "https://advert-api.wildberries.ru/api/advert/v3/adverts"
ACTION_URL = "https://advert-api.wildberries.ru/adv/v0"
# Группа «Отдел коммерции» проверена в рабочем портале Битрикс.
DEFAULT_COMMERCIAL_DIALOG_ID = "chat2901"


def _history_table() -> Table:
    """Создаёт журнал решений, чтобы проверка не смешивалась с исполнением."""
    table = Table(
        "advert_cleanup_log", MetaData(),
        Column("run_id", String, nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("mode", String, nullable=False),
        Column("account", String, nullable=False),
        Column("campaign_id", BigInteger),
        Column("nm_id", BigInteger),
        Column("card_status", String),
        Column("campaign_status", BigInteger),
        Column("action", String),
        Column("result", String, nullable=False),
        Column("reason", Text),
        Index("ix_advert_cleanup_run", "run_id"),
    )
    logger.info("Проверяется таблица истории рекламной задачи в PostgreSQL")
    with Database.get_engine().begin() as connection:
        connection.execute(text("SET LOCAL statement_timeout = '30s'"))
        connection.execute(text("SET LOCAL lock_timeout = '5s'"))
        table.create(connection, checkfirst=True)
    logger.info("Таблица истории рекламной задачи готова")
    return table


def _record(table: Table, **values: object) -> None:
    """Сохраняет аудит кампании с повтором при обрыве соединения PostgreSQL.

    Повтор касается только записи истории. Команда изменения кампании WB
    отсюда никогда не вызывается и при сбое базы не повторяется.
    """
    engine = Database.get_engine()
    for attempt in range(3):
        try:
            with engine.begin() as connection:
                connection.execute(table.insert().values(
                    created_at=datetime.now(timezone.utc), **values,
                ))
            return
        except OperationalError as error:
            sqlstate = getattr(error.orig, "pgcode", None)
            disconnected = error.connection_invalidated or (
                isinstance(sqlstate, str) and sqlstate.startswith("08")
            )
            if not disconnected or attempt == 2:
                raise
            logger.warning("Запись истории рекламы повторяется после потери соединения PostgreSQL | attempt=%s | result=%s",
                           attempt + 1, values.get("result"))
            engine.dispose()
            time.sleep(0.5 * (attempt + 1))


def _latest_status(nm_id: int) -> str | None:
    """Повторно проверяет последний статус SKU среди всех кабинетов перед действием.

    Карточка может мигрировать между кабинетами, поэтому принадлежность
    кампании к кабинету не ограничивает поиск статуса карточки.
    """
    query = text("""
        SELECT status FROM card_status
        WHERE nm_id = :nm_id
        ORDER BY updated_at DESC NULLS LAST, id DESC LIMIT 1
    """)
    with Database.get_engine().connect() as connection:
        connection.execute(text("SET statement_timeout = '30s'"))
        value = connection.execute(query, {"nm_id": nm_id}).scalar()
    return value.strip().lower() if isinstance(value, str) else None


def _account_statuses(nm_ids: set[int]) -> dict[int, str]:
    """Одним запросом выбирает последние статусы SKU для первичного отбора.

    Бизнес-правило: статус определяется последней записью по nm_id среди всех
    кабинетов, включая кабинет, в который карточка мигрировала.
    """
    if not nm_ids:
        return {}
    query = text("""
        SELECT DISTINCT ON (nm_id) nm_id, status
        FROM card_status
        WHERE nm_id = ANY(:nm_ids)
        ORDER BY nm_id, updated_at DESC NULLS LAST, id DESC
    """)
    with Database.get_engine().connect() as connection:
        connection.execute(text("SET statement_timeout = '60s'"))
        rows = connection.execute(query, {"nm_ids": list(nm_ids)})
        return {
            row.nm_id: row.status.strip().lower()
            for row in rows
            if isinstance(row.status, str)
        }


def _product_details(nm_ids: set[int]) -> dict[int, tuple[str | None, str | None]]:
    """Получает wild и предмет подтверждённых SKU для итогового уведомления.

    После миграции SKU кабинет рекламной кампании не определяет справочную
    запись, поэтому выбирается последняя запись товара по самому nm_id.
    """
    if not nm_ids:
        return {}
    query = text("""
        WITH ids AS (
            SELECT unnest(CAST(:nm_ids AS bigint[])) AS nm_id
        )
        SELECT ids.nm_id, article.local_vendor_code AS wild,
               card.subject_name AS subject_name
        FROM ids
        LEFT JOIN LATERAL (
            SELECT local_vendor_code FROM article
            WHERE nm_id = ids.nm_id AND local_vendor_code IS NOT NULL
            ORDER BY created_at DESC NULLS LAST LIMIT 1
        ) AS article ON TRUE
        LEFT JOIN LATERAL (
            SELECT subject_name FROM card_data
            WHERE article_id = ids.nm_id AND subject_name IS NOT NULL
            ORDER BY last_update_time DESC NULLS LAST, id DESC LIMIT 1
        ) AS card ON TRUE
    """)
    with Database.get_engine().connect() as connection:
        rows = connection.execute(query, {"nm_ids": list(nm_ids)})
        return {row.nm_id: (row.wild, row.subject_name) for row in rows}


def _notification_parts(lines: list[str], limit: int = 4000) -> list[str]:
    """Делит первый массовый итог на сообщения в пределах лимита Битрикс.

    При небольшом числе действий отправляется одно сообщение за запуск.
    Строка одной кампании всегда остаётся целой, чтобы SKU не терял контекст.
    """
    header = "Прекращена реклама карточек:"
    parts: list[str] = []
    current = header
    for line in lines:
        candidate = f"{current}\n{line}"
        if len(candidate) <= limit:
            current = candidate
            continue
        if current == header:
            raise ValueError("Одна строка уведомления превышает лимит Битрикс")
        parts.append(current)
        current = f"{header}\n{line}"
        if len(current) > limit:
            raise ValueError("Одна строка уведомления превышает лимит Битрикс")
    if current != header:
        parts.append(current)
    return parts


async def _campaigns(session: aiohttp.ClientSession, token: str) -> list[dict]:
    """Читает все страницы WB, чтобы ни одна кампания кабинета не пропала."""
    params = {"statuses": "4,7,9,11"}
    seen: set[str] = set()
    adverts: list[dict] = []
    for _ in range(1000):
        for attempt in range(3):
            try:
                async with session.get(LIST_URL, params=params, headers={"Authorization": token},
                                       timeout=aiohttp.ClientTimeout(total=20)) as response:
                    if response.status == 429 or response.status >= 500:
                        if attempt < 2:
                            await asyncio.sleep(2 ** attempt)
                            continue
                    if response.status != 200:
                        raise RuntimeError(f"Не удалось прочитать кампании WB, HTTP {response.status}")
                    page = await response.json()
                    break
            except (aiohttp.ClientError, TimeoutError):
                if attempt == 2:
                    raise RuntimeError("Не удалось прочитать кампании WB после повторов") from None
                await asyncio.sleep(2 ** attempt)
        if not isinstance(page, dict) or not isinstance(page.get("adverts"), list):
            raise ValueError("WB вернул некорректный список кампаний")
        adverts.extend(page["adverts"])
        cursor = page.get("next")
        if cursor == "":
            return adverts
        if not isinstance(cursor, str) or not cursor or cursor in seen:
            raise ValueError("WB вернул некорректную следующую страницу кампаний")
        seen.add(cursor)
        params["next"] = cursor
    raise ValueError("Превышено допустимое число страниц кампаний WB")


async def _campaign_by_id(
    session: aiohttp.ClientSession, token: str, campaign_id: int,
) -> dict | None:
    """Сверяет одну кампанию WB по ID непосредственно перед изменением.

    Параметр advertIds нельзя совмещать с фильтрами статусов или курсором.
    При неполном ответе действие по кампании не допускается.
    """
    for attempt in range(3):
        try:
            async with session.get(
                LIST_URL,
                params={"advertIds": str(campaign_id)},
                headers={"Authorization": token},
                timeout=aiohttp.ClientTimeout(total=20),
            ) as response:
                if response.status == 429 or response.status >= 500:
                    if attempt < 2:
                        await asyncio.sleep(2 ** attempt)
                        continue
                if response.status != 200:
                    raise RuntimeError(f"Не удалось проверить кампанию WB, HTTP {response.status}")
                payload = await response.json()
                if not isinstance(payload, dict) or not isinstance(payload.get("adverts"), list):
                    raise ValueError("WB вернул некорректный ответ по кампании")
                matches = [item for item in payload["adverts"]
                           if isinstance(item, dict) and item.get("advertId") == campaign_id]
                if len(matches) > 1 or len(payload["adverts"]) != len(matches):
                    raise ValueError("WB вернул неоднозначный ответ по кампании")
                return matches[0] if matches else None
        except (aiohttp.ClientError, TimeoutError):
            if attempt == 2:
                raise RuntimeError("Не удалось проверить кампанию WB после повторов") from None
            await asyncio.sleep(2 ** attempt)
    raise RuntimeError("Не удалось проверить кампанию WB после повторов")


def _single_nm(advert: dict) -> int | None:
    """Подтверждает правило одного SKU, иначе защищает кампанию от изменения."""
    nms = advert.get("nms")
    if not isinstance(nms, list) or len(nms) != 1:
        return None
    item = nms[0]
    value = item.get("nmId") if isinstance(item, dict) else None
    return value if type(value) is int and value > 0 else None


async def _act(session: aiohttp.ClientSession, token: str, campaign_id: int,
               action: str) -> bool:
    """Выполняет действие WB с повтором только при явном ограничении 429.

    При сетевой ошибке результат действия неизвестен, поэтому повторная
    команда не отправляется без новой проверки состояния кампании.
    """
    for attempt in range(3):
        try:
            async with session.get(
                f"{ACTION_URL}/{action}",
                params={"id": campaign_id},
                headers={"Authorization": token},
                timeout=aiohttp.ClientTimeout(total=20),
            ) as response:
                if response.status == 200:
                    return True
                if response.status == 429 and attempt < 2:
                    logger.warning("WB ограничил действие над кампанией, повтор после паузы | campaign_id=%s | action=%s | attempt=%s",
                                   campaign_id, action, attempt + 1)
                    await asyncio.sleep(2 ** (attempt + 1))
                    continue
                logger.warning("WB не подтвердил действие над кампанией | campaign_id=%s | action=%s | http_status=%s",
                               campaign_id, action, response.status)
                return False
        except (aiohttp.ClientError, TimeoutError) as error:
            logger.warning("Ответ WB на действие не получен, команда не повторяется | campaign_id=%s | action=%s | error_type=%s",
                           campaign_id, action, type(error).__name__)
            return False
    return False


async def advert_cleanup_async(
    execute: bool = False,
    nm_id_filter: int | None = None,
    account_filter: str | None = None,
) -> None:
    """Проверяет закрытые SKU, исполняет действия и уведомляет отдел.

    Без фильтра обрабатываются все кабинеты. При выполнении предварительно
    подтверждается доступ к группе «Отдел коммерции». Ограничения времени
    PostgreSQL защищают задачу от долгого зависания при потере соединения.
    """
    os.environ.setdefault("PGCONNECT_TIMEOUT", "10")
    os.environ.setdefault("PGOPTIONS", "-c statement_timeout=60000")
    dialog_id = os.getenv(
        "ADVERT_CLEANUP_BITRIX_DIALOG_ID", DEFAULT_COMMERCIAL_DIALOG_ID,
    ).strip()
    if execute:
        if not dialog_id:
            raise ValueError("Не задан ID группы Битрикс для боевого режима")
        dialog = await ReadonlyBitrixRESTClient().get_dialog(dialog_id)
        if not isinstance(dialog, dict) or dialog.get("name") != "Отдел коммерции":
            raise RuntimeError("Группа Битрикс «Отдел коммерции» не подтверждена")
    run_id = str(uuid4())
    mode = "execute" if execute else "dry_run"
    logger.info("Начата проверка рекламы карточек | run_id=%s | mode=%s | nm_id_filter=%s | account_filter=%s",
                run_id, mode, nm_id_filter, account_filter)
    table = _history_table()
    successes: list[tuple[str, int, int, str]] = []
    tokens = load_api_tokens()
    if account_filter is not None:
        if account_filter not in tokens:
            raise ValueError(f"Кабинет не найден среди токенов WB: {account_filter}")
        tokens = {account_filter: tokens[account_filter]}
    logger.info("Загружен список кабинетов для проверки рекламы | accounts=%s", len(tokens))
    async with aiohttp.ClientSession() as session:
        async def process(account: str, token: str) -> None:
            """Обрабатывает один кабинет независимо от остальных 25 кабинетов."""
            logger.info("Начато чтение кампаний кабинета | account=%s", account)
            try:
                adverts = await _campaigns(session, token)
            except (RuntimeError, ValueError) as error:
                logger.error("Кабинет рекламы пропущен из-за ошибки чтения | account=%s | error_type=%s",
                             account, type(error).__name__)
                await asyncio.to_thread(_record, table, run_id=run_id, mode=mode,
                                        account=account, result="error", reason="Ошибка чтения кампаний WB")
                raise RuntimeError("Чтение кампаний кабинета WB не удалось") from None
            logger.info("Кампании кабинета получены | account=%s | campaigns=%s", account, len(adverts))
            candidate_ids = {
                nm_id for advert in adverts
                if isinstance(advert, dict)
                for nm_id in [_single_nm(advert)]
                if nm_id is not None
            }
            try:
                statuses = await asyncio.to_thread(_account_statuses, candidate_ids)
            except Exception as error:
                logger.error("Кабинет рекламы пропущен: не удалось прочитать статусы карточек | account=%s | error_type=%s",
                             account, type(error).__name__)
                await asyncio.to_thread(_record, table, run_id=run_id, mode=mode,
                                        account=account, result="error", reason="Ошибка чтения card_status")
                raise RuntimeError("Чтение статусов карточек кабинета не удалось") from None
            logger.info("Статусы карточек кабинета получены | account=%s | sku=%s | statuses=%s",
                        account, len(candidate_ids), len(statuses))
            for advert in adverts:
                campaign_id = advert.get("advertId")
                status = advert.get("status")
                if type(campaign_id) is not int or type(status) is not int:
                    logger.warning("Кампания пропущена из-за некорректного ID или статуса | account=%s", account)
                    continue
                nm_id = _single_nm(advert)
                values = dict(run_id=run_id, mode=mode, account=account,
                              campaign_id=campaign_id, nm_id=nm_id,
                              campaign_status=status)
                if nm_id_filter is not None and nm_id != nm_id_filter:
                    continue
                if nm_id is None:
                    logger.warning("Кампания пропущена из-за неподтверждённого единственного SKU | account=%s | campaign_id=%s", account, campaign_id)
                    await asyncio.to_thread(_record, table, **values, result="skipped", reason="Состав кампании не подтверждён")
                    continue
                card_status = statuses.get(nm_id)
                if card_status not in BLOCKED:
                    continue
                values["card_status"] = card_status
                action = "delete" if status == 4 else "stop" if status in (9, 11) else None
                if action is None:
                    await asyncio.to_thread(_record, table, **values, result="skipped", reason="Кампания уже завершена")
                    continue
                values["action"] = action
                if not execute:
                    await asyncio.to_thread(_record, table, **values, result="planned")
                    continue
                try:
                    match = await _campaign_by_id(session, token, campaign_id)
                except (RuntimeError, ValueError):
                    await asyncio.to_thread(_record, table, **values, result="skipped", reason="Повторное чтение WB не удалось")
                    logger.warning("Кампания пропущена: повторное чтение WB не удалось | account=%s | campaign_id=%s", account, campaign_id)
                    continue
                if match is None or match.get("status") != status or _single_nm(match) != nm_id:
                    await asyncio.to_thread(_record, table, **values, result="skipped", reason="Кампания изменилась перед действием")
                    continue
                if await asyncio.to_thread(_latest_status, nm_id) not in BLOCKED:
                    await asyncio.to_thread(_record, table, **values, result="skipped", reason="Статус карточки изменился")
                    continue
                await asyncio.to_thread(_record, table, **values, result="pending")
                accepted = await _act(session, token, campaign_id, action)
                confirmed = False
                if accepted:
                    for attempt in range(5):
                        if attempt:
                            await asyncio.sleep(2 ** (attempt - 1))
                        try:
                            changed = await _campaign_by_id(session, token, campaign_id)
                        except (RuntimeError, ValueError):
                            logger.warning("Повторное чтение результата WB не удалось | account=%s | campaign_id=%s | attempt=%s",
                                           account, campaign_id, attempt + 1)
                            continue
                        confirmed = changed is None or changed.get("status") not in (4, 9, 11)
                        if confirmed:
                            break
                if confirmed:
                    successes.append((account, nm_id, campaign_id, action))
                    logger.info("Действие над кампанией подтверждено WB | account=%s | campaign_id=%s | nm_id=%s | action=%s",
                                account, campaign_id, nm_id, action)
                await asyncio.to_thread(_record, table, **values, result="confirmed" if confirmed else "uncertain")

        results = await asyncio.gather(
            *(process(account, token) for account, token in tokens.items()),
            return_exceptions=True,
        )
        failed_accounts: list[str] = []
        for account, result in zip(tokens, results):
            if isinstance(result, BaseException):
                logger.error("Обработка кабинета прервана, остальные кабинеты продолжили работу | account=%s | error_type=%s",
                             account, type(result).__name__)
                failed_accounts.append(account)
    if execute and successes:
        try:
            details = await asyncio.to_thread(
                _product_details, {nm_id for _, nm_id, _, _ in successes}
            )
            lines = []
            for account, nm_id, campaign_id, action in successes:
                wild, subject = details.get(nm_id, (None, None))
                if not wild or not subject:
                    logger.warning("Не все сведения о товаре найдены для уведомления | nm_id=%s | wild_found=%s | subject_found=%s",
                                   nm_id, bool(wild), bool(subject))
                lines.append(
                    f"{account}: SKU {nm_id}, wild {wild or 'не найден'}, "
                    f"предмет {subject or 'не найден'}, кампания {campaign_id}, {action}"
                )
            messages = _notification_parts(lines)
            client = ReadonlyBitrixRESTClient()
            for part_number, message in enumerate(messages, start=1):
                await client.send_chat_message(dialog_id, message)
                _record(table, run_id=run_id, mode=mode, account="Отдел коммерции",
                        result="notification_sent",
                        reason=f"Часть {part_number}/{len(messages)}, кампаний: {len(successes)}")
        except Exception as error:
            logger.error("Не удалось отправить итог в Битрикс | error_type=%s", type(error).__name__)
            _record(table, run_id=run_id, mode=mode, account="Отдел коммерции",
                    result="notification_error", reason=type(error).__name__)
            raise RuntimeError("Итоговое уведомление Битрикс не отправлено") from None
    logger.info("Проверка рекламы завершена | run_id=%s | mode=%s | changed=%s", run_id, mode, len(successes))
    if failed_accounts:
        raise RuntimeError(
            "Обработка рекламных кабинетов прервалась с ошибкой: "
            + ", ".join(failed_accounts)
        )


def advert_cleanup() -> None:
    """Запускает ежедневное исполнение либо явную проверку без действий WB.

    После первичного прогона регулярный режим по умолчанию исполняет действия
    во всех кабинетах. Для безопасной проверки задаётся EXECUTE=0.
    """
    raw_execute = os.getenv("ADVERT_CLEANUP_EXECUTE", "1").strip()
    if raw_execute not in {"0", "1"}:
        raise ValueError("ADVERT_CLEANUP_EXECUTE должен быть 0 или 1")
    execute = raw_execute == "1"
    account_filter = os.getenv("ADVERT_CLEANUP_ACCOUNT", "").strip() or None
    raw_nm_id = os.getenv("ADVERT_CLEANUP_NM_ID", "").strip()
    if raw_nm_id and (not raw_nm_id.isdecimal() or int(raw_nm_id) < 1):
        raise ValueError("ADVERT_CLEANUP_NM_ID должен быть положительным числом")
    nm_id_filter = int(raw_nm_id) if raw_nm_id else None
    asyncio.run(advert_cleanup_async(
        execute=execute, nm_id_filter=nm_id_filter, account_filter=account_filter,
    ))
