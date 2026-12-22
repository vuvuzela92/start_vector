"""Оценка запаса ФБО в днях по текущему остатку и заказному спросу."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from zoneinfo import ZoneInfo

from gspread.utils import rowcol_to_a1

from src_oop.core.database import Database
from src_oop.core.my_gspread import GoogleTabs
from src_oop.jobs.fbs_stocks.config import UNIT_FBO_SPREADSHEET_ID
from src_oop.jobs.unit.config import unit_gs

logger = logging.getLogger(__name__)

# Это запас по заказному спросу, а не классическая оборачиваемость среднего остатка.
PERIOD_DAYS = 28
TARGET_COLUMN = "Оборачиваемость ФБО"

# Актуальный поток исключает повторный учёт legacy orders/sales и дату продажи
# вместо даты создания заказа. Складские строки агрегируются до соединения.
TURNOVER_QUERY = """
WITH snapshot AS (
    SELECT MAX(snapshot_date) AS snapshot_date
    FROM wb_stock_2
    WHERE snapshot_date <= :today
), stocks AS (
    SELECT nm_id, SUM(quantity) AS quantity
    FROM wb_stock_2
    WHERE snapshot_date = (SELECT snapshot_date FROM snapshot)
      AND nm_id = ANY(:articles)
    GROUP BY nm_id
), period_orders AS (
    SELECT nm_id, status
    FROM wb_order_feed
    WHERE data_source = 'order_feed'
      AND warehouse_type = 'wb'
      AND created_at >= :period_start
      AND created_at < :period_end
), orders AS (
    SELECT nm_id, COUNT(*) AS orders_count
    FROM period_orders
    WHERE status NOT IN ('cancel', 'return', 'returnDefective')
      AND nm_id = ANY(:articles)
    GROUP BY nm_id
)
SELECT requested.nm_id, stocks.quantity,
       COALESCE(orders.orders_count, 0) AS orders_count,
       snapshot.snapshot_date,
       (SELECT COUNT(*) FROM period_orders) AS source_orders_count
FROM unnest(CAST(:articles AS bigint[])) AS requested(nm_id)
CROSS JOIN snapshot
LEFT JOIN stocks ON stocks.nm_id = requested.nm_id
LEFT JOIN orders ON orders.nm_id = requested.nm_id
"""


def parse_article(value: object, cell: str) -> int | None:
    """Разбирает артикул UNIT, пропуская пустые строки без смещения выгрузки.

    Пробелы по краям удаляются; дробные и неположительные SKU запрещены.
    Ошибка содержит адрес ячейки, но не её потенциально чувствимое содержимое.
    """
    raw = str(value).strip() if value is not None else ""
    if not raw:
        return None
    try:
        number = Decimal(raw)
        if not number.is_finite() or number <= 0 or number != number.to_integral_value():
            raise InvalidOperation
        if number > 9223372036854775807:
            raise InvalidOperation
        return int(number)
    except InvalidOperation as error:
        raise ValueError(
            f"Расчёт оборачиваемости остановлен: некорректный артикул, "
            f"лист='{unit_gs.sheet}', ячейка='{cell}'."
        ) from error


def calculate_turnover(quantity: object, orders_count: int) -> float | str:
    """Считает дни запаса ФБО по 28 дням заказов, округляя до десятых.

    Нет строки остатка — не нулевой запас. Нет спроса — не ноль дней.
    Отрицательный или нечисловой остаток запрещает публикацию результата.
    """
    if quantity is None:
        return "Нет данных об остатке"
    try:
        stock = Decimal(str(quantity))
    except InvalidOperation:
        raise ValueError(
            "Расчёт оборачиваемости остановлен: остаток ФБО не является числом."
        ) from None
    if not stock.is_finite() or stock < 0 or orders_count < 0:
        raise ValueError("Расчёт оборачиваемости остановлен: некорректный остаток или спрос.")
    if orders_count == 0:
        return "Нет заказов"
    return float((stock * PERIOD_DAYS / orders_count).quantize(
        Decimal("0.1"), rounding=ROUND_HALF_UP,
    ))


def update_fbo_turnover_in_unit() -> None:
    """Публикует запас ФБО в днях по каждому числовому артикулу основной UNIT.

    Берёт последний снимок quantity без товаров в пути и 28 завершённых
    московских дней заказов по created_at. Исключает отмены и оба вида
    возвратов, но сохраняет заказы в доставке. Использует только order_feed,
    без legacy-дублей. Полнота загрузки потока остаётся ответственностью
    загрузчика: отсутствие всех заказов ФБО за период блокирует запись.
    Отсутствие снимка также блокирует запись; устаревший снимок логируется.
    Пишет только существующую целевую колонку, очищая её старый хвост.
    Перед каждой попыткой записи проверяет неизменность артикулов и заголовков.
    Ошибки БД передаются без строки подключения; сбои Sheets обслуживает
    общий retry-клиент. Остальные этапы задачи могут завершаться независимо.
    """
    sheet = GoogleTabs(
        table_title=unit_gs.title, sheet_title=unit_gs.sheet,
        spreadsheet_id=UNIT_FBO_SPREADSHEET_ID,
    )
    worksheet = sheet.sheet_title
    headers = sheet.execute_with_retry("Чтение заголовков оборачиваемости ФБО", worksheet.row_values, 1)
    for name in ("Артикул", TARGET_COLUMN):
        if headers.count(name) != 1:
            raise ValueError(f"В MAIN (tested) требуется ровно одна колонка '{name}'.")
    article_column = headers.index("Артикул") + 1
    target_column = headers.index(TARGET_COLUMN) + 1
    article_letter = rowcol_to_a1(1, article_column)[:-1]
    target_letter = rowcol_to_a1(1, target_column)[:-1]
    raw_articles, old_values = sheet.execute_with_retry(
        "Чтение артикулов и оборачиваемости ФБО", worksheet.batch_get,
        [f"{article_letter}2:{article_letter}", f"{target_letter}2:{target_letter}"],
    )
    articles = [parse_article(row[0] if row else "", f"{article_letter}{index}")
                for index, row in enumerate(raw_articles, start=2)]
    if not any(article is not None for article in articles):
        raise ValueError("Выгрузка оборачиваемости остановлена: в UNIT нет артикулов.")
    period_end = datetime.now(ZoneInfo("Europe/Moscow")).replace(
        hour=0, minute=0, second=0, microsecond=0,
    )
    try:
        rows = Database.read_sql_to_dict(TURNOVER_QUERY, params={
            "articles": sorted({article for article in articles if article is not None}),
            "today": period_end.date(), "period_end": period_end,
            "period_start": period_end - timedelta(days=PERIOD_DAYS),
        })
    except Exception as error:
        raise RuntimeError(
            f"Чтение данных оборачиваемости ФБО прервано: {type(error).__name__}."
        ) from None
    if not rows or rows[0]["snapshot_date"] is None:
        raise ValueError("Оборачиваемость не обновлена: нет снимка остатков ФБО.")
    if not rows[0]["source_orders_count"]:
        raise ValueError("Оборачиваемость не обновлена: нет заказов ФБО в потоке за период.")
    snapshot_date = rows[0]["snapshot_date"]
    if snapshot_date < period_end.date():
        logger.warning(
            "Расчёт оборачиваемости продолжается по устаревшему снимку ФБО: дата=%s.",
            snapshot_date,
        )
    lookup = {int(row["nm_id"]): calculate_turnover(row["quantity"], row["orders_count"])
              for row in rows}
    values = [[lookup[article] if article is not None else ""] for article in articles]
    values.extend([[""] for _ in range(max(0, len(old_values) - len(values)))])

    def write_values() -> None:
        """Защищает адресную запись от перестановки строк между чтением и retry.

        При изменении списка артикулов или заголовков прерывает этап вместо
        записи рассчитанных значений чужим товарам; следующий запуск перечитает лист.
        """
        if worksheet.row_values(1) != headers or worksheet.get(
            f"{article_letter}2:{article_letter}"
        ) != raw_articles:
            raise ValueError("Выгрузка оборачиваемости остановлена: структура UNIT изменилась.")
        worksheet.update(
            range_name=f"{target_letter}2:{target_letter}{len(values) + 1}",
            values=values, value_input_option="RAW",
        )

    sheet.execute_with_retry("Запись оборачиваемости ФБО", write_values)
    logger.info(
        "Оборачиваемость ФБО обновлена: лист=%s, колонка=%s, строк=%s, "
        "снимок=%s, период=%s — %s (конец не включён).",
        unit_gs.sheet, target_letter, len(values), snapshot_date,
        (period_end - timedelta(days=PERIOD_DAYS)).date(), period_end.date(),
    )
