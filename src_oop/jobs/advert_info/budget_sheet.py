import logging
from collections import defaultdict
from datetime import timedelta, timezone

from sqlalchemy import text

from src_oop.core.database import Database
from src_oop.core.my_gspread import GoogleTabs
from src_oop.jobs.advert_info.client import BudgetResult
from src_oop.jobs.autopilot.config import MONITORING_TABLE_ID, MONITORING_TABLE_TITLE

logger = logging.getLogger(__name__)

HEADERS = (
    "Кабинет", "Артикул WB", "Артикул продавца", "Бюджет РК", "Валюта",
    "Тип оплаты", "Всего РК", "Без бюджета", "ID кампаний", "Названия кампаний",
    "Статусы РК", "Проверено с (МСК)",
)


def split_budget(total: int, articles: set[int]) -> dict[int, int]:
    """Делит бюджет РК в копейках, отдавая остаток по копейке меньшим артикулам WB."""
    if not articles:
        raise ValueError("У кампании с бюджетом нет артикулов, публикация отменена.")
    share, remainder = divmod(total * 100, len(articles))
    return {
        article: share + int(index < remainder)
        for index, article in enumerate(sorted(articles))
    }


def build_rows(results: dict[str, BudgetResult], vendors: dict[int, str]) -> list[list]:
    """Суммирует доли доступных бюджетов по уникальным артикулам каждой кампании.

    Пустая сумма отличается от нуля. Время самой ранней проверки показывает
    давность данных. Разные валюты одного артикула складывать нельзя.
    """
    statuses = {4: "Готова к запуску", 9: "Активна", 11: "На паузе"}
    moscow = timezone(timedelta(hours=3))
    rows = []
    for account, result in sorted(results.items()):
        budgets = {row["campaign_id"]: row for row in result.rows}
        groups = defaultdict(dict)
        members = defaultdict(set)
        for campaign in result.campaigns:
            for nm in campaign.get("nms") or []:
                groups[nm["nmId"]][campaign["advertId"]] = campaign
                members[campaign["advertId"]].add(nm["nmId"])
        totals = defaultdict(int)
        for campaign_id, budget in budgets.items():
            for article, amount in split_budget(budget["total"], members[campaign_id]).items():
                totals[article] += amount
        for article, campaigns in sorted(groups.items()):
            ids = sorted(campaigns)
            known = [budgets[i] for i in ids if i in budgets]
            currencies = {row["currency"] for row in known}
            if len(currencies) > 1:
                raise ValueError(f"Разные валюты бюджетов артикула {article}, публикация отменена.")
            settings = [campaigns[i]["settings"] for i in ids]
            payments = sorted({item.get("paymentType") or "—" for item in settings})
            checked = min((row["checked_at"] for row in known), default=None)
            rows.append([
                account, article, vendors.get(article) or "",
                totals[article] / 100 if known else "",
                next(iter(currencies), ""), ", ".join(payments), len(ids), len(ids) - len(known),
                ", ".join(map(str, ids)),
                " | ".join(item.get("name") or "—" for item in settings),
                " | ".join(statuses[campaigns[i]["status"]] for i in ids),
                checked.astimezone(moscow).strftime("%d.%m.%Y %H:%M:%S") if checked else "",
            ])
    return rows


def publish_budgets(results: dict[str, BudgetResult]) -> None:
    """Обновляет только A:L листа бюджетов по всем кабинетам после записи в БД.

    Артикулы продавца читаются одним запросом. Пустая выборка и чужой заголовок
    защищают предыдущий отчёт от перезаписи. Повторы запросов выполняет GoogleTabs.
    """
    ids = {nm["nmId"] for result in results.values() for campaign in result.campaigns
           for nm in campaign.get("nms") or []}
    if not ids:
        logger.warning("Нет артикулов WB, прежний отчёт о бюджетах оставлен без изменений.")
        return
    with Database.get_engine().connect() as connection:
        vendors = dict(connection.execute(
            text("SELECT nm_id, vendor_code FROM article WHERE nm_id = ANY(:ids)"),
            {"ids": list(ids)},
        ).tuples().all())
    rows = build_rows(results, vendors)
    if len(rows) != len(ids):
        raise ValueError("Артикул WB найден в разных кабинетах, публикация отменена.")
    connector = GoogleTabs(
        table_title=MONITORING_TABLE_TITLE, sheet_title="Бюджеты РК",
        spreadsheet_id=MONITORING_TABLE_ID,
    )
    sheet = connector.sheet_title
    if sheet.id != 25949565:
        raise ValueError("Изменился идентификатор листа бюджетов, запись отменена.")
    run = connector.execute_with_retry
    previous = run("Проверка артикулов отчёта", sheet.get, "A1:L1")
    if any(previous) and tuple(previous[0]) != HEADERS:
        raise ValueError("Заголовки листа бюджетов изменены, запись отменена.")
    old_size = len(run("Проверка длины отчёта", sheet.get, "B:B"))
    values = [list(HEADERS), *rows]
    if len(values) > sheet.row_count:
        run("Расширение листа бюджетов", sheet.resize, rows=len(values))
    # Убираем только устаревшие строки прежней выгрузки в пределах A:L.
    values.extend([[""] * len(HEADERS)] * max(0, old_size - len(values)))
    connector.update_range(f"A1:L{len(values)}", values, value_input_option="RAW")
    logger.info(
        "Бюджеты выгружены в Google Sheets | артикулов=%s | без артикула продавца=%s",
        len(rows), sum(not row[2] for row in rows),
    )
