import asyncio
from unittest import TestCase
from unittest.mock import AsyncMock, MagicMock, patch

# Импорт общего загрузчика требует путей даже при подмене запросов к WB.
with patch.dict("os.environ", {"CREDS_DIR": "tests", "TOKENS_FILE": "unused"}):
    from src_oop.jobs.advert_info.budget import advert_budget
    from src_oop.jobs.advert_info.budget_sheet import build_rows, split_budget
    from src_oop.jobs.advert_info.client import BudgetResult, WBAdvertInfoClient
    from src_oop.jobs.advert_info.normalizer import AdvertInfoNormalizer
    from src_oop.jobs.advert_info.repository import AdvertInfoRepository


def response(payload: dict, status: int = 200) -> MagicMock:
    """Имитирует ответ WB для проверки обработки страниц и лимитов без сети."""
    context = MagicMock()
    result = context.__aenter__.return_value
    result.status = status
    result.headers = {"Retry-After": "7"}
    result.json = AsyncMock(return_value=payload)
    return context


class AdvertBudgetTests(TestCase):
    def test_article_budgets(self) -> None:
        """Делит бюджет без повторного учёта артикула и отличает ноль от пропуска."""
        from datetime import UTC, datetime

        campaigns = [
            {"advertId": i, "status": 9, "settings": {"paymentType": payment},
             "nms": [{"nmId": nm} for nm in articles]}
            for i, payment, articles in [
                (1, "cpm", [10, 10, 20]), (2, "cpc", [10]), (3, "cpm", [10, 30]),
                (4, "cpm", [40]),
            ]
        ]
        budgets = [
            {"campaign_id": i, "total": total, "currency": "RUB", "checked_at": datetime.now(UTC)}
            for i, total in [(1, 100), (2, 20), (4, 0)]
        ]
        rows = build_rows({"A": BudgetResult(budgets, [3], campaigns)}, {10: "SKU"})
        self.assertEqual(rows[0][2:8], ["SKU", 70, "RUB", "cpc, cpm", 3, 1])
        self.assertEqual([row[3] for row in rows], [70, 50, "", 0])

    def test_split_remainder(self) -> None:
        """Остаток копеек распределяется детерминированно без потери бюджета."""
        shares = split_budget(101, {30, 20, 10})
        self.assertEqual(shares, {10: 3367, 20: 3367, 30: 3366})
        self.assertEqual(sum(shares.values()), 10100)

    def test_empty_account(self) -> None:
        """Без кампаний в статусах 4, 9 и 11 запрос остатков не нужен."""
        session = MagicMock()
        session.request.return_value = response({"adverts": [], "next": ""})
        rows = asyncio.run(WBAdvertInfoClient().fetch_budgets(session, "A", "test"))
        self.assertEqual(rows, BudgetResult([], []))
        session.request.assert_called_once()

    def test_existing_table(self) -> None:
        """Старый справочник получает новые поля перед записью кампаний."""
        database = MagicMock()
        frame = AdvertInfoNormalizer().normalize([{
            "account": "A",
            "adverts": [{
                "advertId": 10, "status": 11,
                "settings": {"placements": ["search"]},
            }],
        }])
        with patch("src_oop.jobs.advert_info.repository.inspect") as inspector:
            inspector.return_value.get_columns.return_value = [{"name": "campaign_id"}]
            AdvertInfoRepository(database).save(frame)
        connection = database.get_engine.return_value.begin.return_value.__enter__.return_value
        sql = str(connection.execute.call_args.args[0])
        self.assertIn("updated_at TIMESTAMPTZ", sql)
        self.assertIn("status BIGINT", sql)
        database.sync_data_to_postgres.assert_called_once()

    def test_batches_and_retry(self) -> None:
        """Проверяет пагинацию, повтор после 429 и сохранение нулевого бюджета."""
        session = MagicMock()
        campaigns = [{"advertId": i, "status": (4, 9, 11)[i % 3]} for i in range(1, 52)]
        balances = [{"advertId": i, "total": 0, "currency": "RUB"} for i in range(1, 52)]
        session.request.side_effect = [
            response({"adverts": campaigns[:50], "next": "page2"}),
            response({"adverts": campaigns[50:], "next": ""}),
            response({}, 429),
            response({"adverts": balances[:50]}),
            response({"adverts": balances[50:]}),
        ]
        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            rows = asyncio.run(WBAdvertInfoClient().fetch_budgets(session, "A", "test"))
        assert len(rows.rows) == 51 and rows.rows[0]["total"] == 0
        self.assertEqual(session.request.call_args_list[0].kwargs["params"]["statuses"], "4,9,11")
        assert session.request.call_args.kwargs["json"] == {"advertIds": [51]}
        sleep.assert_any_await(7)
        sleep.assert_any_await(3)

    def test_incomplete_budget(self) -> None:
        """Пропущенный остаток нельзя заменять нулём."""
        session = MagicMock()
        session.request.side_effect = [
            response({"adverts": [{"advertId": 1, "status": 9}], "next": ""}),
            response({"adverts": []}),
        ]
        result = asyncio.run(WBAdvertInfoClient().fetch_budgets(session, "A", "test"))
        self.assertEqual(result.rows, [])
        self.assertEqual(result.missing_ids, [1])

    def test_failed_budget_batch_preserves_other_batches(self) -> None:
        """Сбой средней пачки сохраняет первую и не мешает последней."""
        session = MagicMock()
        session.request.side_effect = [
            response({"adverts": [{"advertId": i, "status": 9} for i in range(1, 102)], "next": ""}),
            response({"adverts": [{"advertId": 1, "total": 12, "currency": "RUB"}]}),
            response({"detail": "bad request"}, 400),
            response({"adverts": [{"advertId": 101, "total": 15, "currency": "RUB"}]}),
        ]
        with patch("asyncio.sleep", new_callable=AsyncMock):
            result = asyncio.run(WBAdvertInfoClient().fetch_budgets(session, "A", "test"))
        self.assertEqual([row["campaign_id"] for row in result.rows], [1, 101])
        self.assertEqual(result.failed_ids, list(range(51, 101)))

    def test_failed_batch_saves_before_reporting_incomplete(self) -> None:
        """Сохраняет полученный остаток, но запрещает публикацию при сбое пачки."""
        row = {"account": "A", "campaign_id": 1}
        with (
            patch("src_oop.jobs.advert_info.service.load_api_tokens", return_value={"A": "a"}),
            patch.object(WBAdvertInfoClient, "fetch_budgets",
                         return_value=BudgetResult([row], [2], failed_ids=[2])),
            patch("src_oop.jobs.advert_info.budget.publish_budgets") as publish,
            patch("src_oop.jobs.advert_info.budget.Database.sync_data_to_postgres") as save,
            self.assertRaisesRegex(RuntimeError, "проверены не полностью"),
        ):
            advert_budget()
        self.assertEqual(save.call_args.kwargs["data"], [row])
        publish.assert_not_called()

    def test_unavailable_campaign(self) -> None:
        """Ошибки WB с ID и без него не блокируют доступные бюджеты пакета."""
        for status, detail in [(400, "advert not found: 5"), (404, "advert not found")]:
            with self.subTest(status=status), patch("asyncio.sleep", new_callable=AsyncMock):
                session = MagicMock()
                session.request.side_effect = [
                    response({"adverts": [{"advertId": 5, "status": 11},
                                          {"advertId": 6, "status": 4}], "next": ""}),
                    response({"detail": detail}, status),
                    *([response({"detail": detail}, 404)] if status == 404 else []),
                    response({"adverts": [{"advertId": 6, "total": 12, "currency": "RUB"}]}),
                ]
                result = asyncio.run(WBAdvertInfoClient().fetch_budgets(session, "A", "test"))
                self.assertEqual(result.missing_ids, [5])
                self.assertEqual(result.rows[0]["campaign_id"], 6)

    def test_repeated_cursor(self) -> None:
        """Повтор страницы прерывает загрузку неполного справочника."""
        session = MagicMock()
        session.request.return_value = response({"adverts": [], "next": "same"})
        with self.assertRaisesRegex(ValueError, "курсор"):
            asyncio.run(WBAdvertInfoClient().fetch_account_campaigns(session, "A", "test"))

    def test_v3_campaign(self) -> None:
        """Проверяет перенос общей ставки и типа оплаты в справочник для автопилота."""
        campaign = {
            "advertId": 11, "status": 9,
            "settings": {"paymentType": "cpm", "placements": ["combined"]},
            "nms": [{"nmId": 2, "bids": [{"type": "combined", "value": 500}]}],
            "timestamps": {"created": "2026-12-06T10:00:00+03:00"},
        }
        row = AdvertInfoNormalizer().normalize([{"account": "A", "adverts": [campaign]}]).iloc[0]
        assert row.search_bid == row.recommendations_bid == 500
        assert row.payment_type == "cpm" and row.status == 9
        assert row.updated_at.tzinfo and row.created_at_campaign.day == 6

    def test_missing_ids_only_warn(self) -> None:
        """Каждый пропуск WB даёт предупреждение и не мешает записи других бюджетов."""
        row = {"account": "A", "campaign_id": 1}
        with (
            patch("src_oop.jobs.advert_info.service.load_api_tokens", return_value={"A": "a"}),
            patch.object(WBAdvertInfoClient, "fetch_budgets", return_value=BudgetResult([row], [2, 3])),
            patch("src_oop.jobs.advert_info.budget.publish_budgets"),
            patch("src_oop.jobs.advert_info.budget.Database.sync_data_to_postgres") as save,
            self.assertLogs("src_oop.jobs.advert_info.budget", level="WARNING") as logs,
        ):
            advert_budget()
        self.assertEqual(save.call_args.kwargs["data"], [row])
        self.assertEqual([record.levelname for record in logs.records], ["WARNING", "WARNING"])
        for campaign_id, message in zip([2, 3], logs.output, strict=True):
            self.assertIn(f"account=A | campaign_id={campaign_id}", message)

    def test_partial_failure(self) -> None:
        """Сбой кабинета не препятствует записи проверенных остатков других продавцов."""
        row = {"account": "B", "campaign_id": 1}
        with (
            patch("src_oop.jobs.advert_info.service.load_api_tokens", return_value={"A": "a", "B": "b"}),
            patch.object(
                WBAdvertInfoClient, "fetch_budgets",
                side_effect=[TimeoutError(), BudgetResult([row], [2])],
            ),
            patch("src_oop.jobs.advert_info.budget.Database.sync_data_to_postgres") as save,
            self.assertRaisesRegex(RuntimeError, "проверены не полностью"),
        ):
            advert_budget()
        assert save.call_args.kwargs["data"] == [row]
