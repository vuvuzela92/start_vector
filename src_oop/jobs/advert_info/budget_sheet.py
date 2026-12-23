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


def publish_budgets(results: dict[str, BudgetResult], *, second_sheet: bool = False) -> None:
    """Обновляет только A:L листа бюджетов по всем кабинетам после записи в БД.

    Артикулы продавца читаются одним запросом. Пустая выборка и чужой заголовок
    защищают предыдущий отчёт от перезаписи. Повторы запросов выполняет GoogleTabs.
    Явный выбор второй вкладки не меняет назначение планового запуска.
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
    account_articles = {
        (account, nm["nmId"])
        for account, result in results.items()
        for campaign in result.campaigns
        for nm in campaign.get("nms") or []
    }
    if len(rows) != len(account_articles):
        raise ValueError("Артикул WB найден в разных кабинетах, публикация отменена.")
    target_title = "Бюджеты РК 2" if second_sheet else "Бюджеты РК"
    connector = GoogleTabs(
        table_title=MONITORING_TABLE_TITLE, sheet_title=target_title,
        spreadsheet_id=MONITORING_TABLE_ID,
    )
    sheet = connector.sheet_title
    if sheet.title != target_title or (sheet.id == 25949565) == second_sheet:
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


def publish_saved_budgets_to_second_sheet() -> None:
    """Публикует остатки из БД на второй лист, относя весь бюджет к первому артикулу.

    Кампании без сохранённого артикула и бюджета пропускаются. Сбор WB не
    повторяется; старые значения checked_at сохраняются как есть.
    """
    with Database.get_engine().connect() as connection:
        records = connection.execute(text("""
            SELECT i.account, i.campaign_id, i.nm_id, i.campaign_name,
                   i.payment_type, i.status, b.total, b.currency, b.checked_at
            FROM public.advert_campaigns_info AS i
            LEFT JOIN public.advert_campaigns_budget AS b
              ON b.account = i.account AND b.campaign_id = i.campaign_id
            WHERE i.status IN (4, 9, 11) AND i.nm_id IS NOT NULL
              AND i.account IS NOT NULL
        """)).mappings().all()
    results: dict[str, BudgetResult] = {}
    skipped = 0
    for record in records:
        try:
            article = int(str(record["nm_id"]).split(",", maxsplit=1)[0].strip())
        except ValueError:
            skipped += 1
            continue
        account = record["account"]
        result = results.setdefault(account, BudgetResult([], [], []))
        result.campaigns.append({
            "advertId": record["campaign_id"],
            "status": record["status"],
            "settings": {
                "name": record["campaign_name"],
                "paymentType": record["payment_type"],
            },
            "nms": [{"nmId": article}],
        })
        if record["total"] is not None and record["checked_at"] is not None:
            result.rows.append({
                "campaign_id": record["campaign_id"],
                "total": record["total"],
                "currency": record["currency"],
                "checked_at": record["checked_at"],
            })
        else:
            result.missing_ids.append(record["campaign_id"])
    logger.info(
        "Отчёт бюджетов подготовлен из БД | кампаний=%s | "
        "пропущено без числового артикула=%s",
        len(records), skipped,
    )
    publish_budgets(results, second_sheet=False)
