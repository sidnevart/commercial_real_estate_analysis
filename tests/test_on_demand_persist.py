"""
Тесты для bot/sheets_persist.py — запись on-demand результатов /market и /evaluate
в те же Google Sheets, что и утренний парсинг (cian_sale_all/cian_rent_all + on_demand_results).
"""
import pytest
from unittest.mock import patch, MagicMock
from types import SimpleNamespace


def _offer(oid: str, otype: str, area: float = 100.0, price: float = 10_000_000.0):
    from core.models import Offer
    return Offer(
        id=oid, title="t", address="Москва, Тверская 1", area=area,
        price=price, url="http://x", type=otype, lot_uuid="",
    )


class TestPersistOnDemandAnalogs:
    def test_split_and_stamp_uuid(self):
        from bot.sheets_persist import persist_on_demand_analogs, SALE_SHEET, RENT_SHEET
        sale = [_offer("s1", "sale"), _offer("s2", "sale")]
        rent = [_offer("r1", "rent")]
        with patch("parser.google_sheets.push_offers") as mock_push:
            lot_uuid = persist_on_demand_analogs(sale + rent, "/market")
        assert lot_uuid and isinstance(lot_uuid, str) and len(lot_uuid) > 8
        # Все офферы получили один и тот же lot_uuid
        for o in sale + rent:
            assert o.lot_uuid == lot_uuid
        # push_offers вызван для sale и rent листов с правильными офферами
        assert mock_push.call_count == 2
        called_sheets = {c.args[0] for c in mock_push.call_args_list}
        assert called_sheets == {SALE_SHEET, RENT_SHEET}
        sale_call = next(c for c in mock_push.call_args_list if c.args[0] == SALE_SHEET)
        rent_call = next(c for c in mock_push.call_args_list if c.args[0] == RENT_SHEET)
        assert len(sale_call.args[1]) == 2
        assert len(rent_call.args[1]) == 1

    def test_only_sale(self):
        from bot.sheets_persist import persist_on_demand_analogs, SALE_SHEET
        sale = [_offer("s1", "sale")]
        with patch("parser.google_sheets.push_offers") as mock_push:
            persist_on_demand_analogs(sale, "/market")
        assert mock_push.call_count == 1
        assert mock_push.call_args_list[0].args[0] == SALE_SHEET

    def test_empty_offers(self):
        from bot.sheets_persist import persist_on_demand_analogs
        with patch("parser.google_sheets.push_offers") as mock_push:
            lot_uuid = persist_on_demand_analogs([], "/market")
        assert lot_uuid  # uuid всё равно сгенерирован
        assert mock_push.call_count == 0

    def test_push_failure_does_not_raise(self):
        from bot.sheets_persist import persist_on_demand_analogs
        with patch("parser.google_sheets.push_offers", side_effect=RuntimeError("api down")):
            lot_uuid = persist_on_demand_analogs([_offer("s1", "sale")], "/market")
        assert lot_uuid == ""  # неудача → пустой uuid, но исключения нет

    def test_historical_rows_are_not_republished_as_current_offers(self):
        from bot.sheets_persist import persist_on_demand_analogs, SALE_SHEET

        current = _offer("live-1", "sale")
        current.source = "live"
        historical = _offer("archive-1", "sale")
        historical.source = "historical_csv"

        with patch("parser.google_sheets.push_offers") as mock_push:
            lot_uuid = persist_on_demand_analogs(
                [current, historical], "/market"
            )

        assert lot_uuid
        mock_push.assert_called_once_with(SALE_SHEET, [current])
        assert current.lot_uuid == lot_uuid
        assert historical.lot_uuid == ""


class TestPersistOnDemandSummary:
    def _svc_with_header(self, header_present: bool):
        svc = MagicMock()
        if header_present:
            from bot.sheets_persist import ON_DEMAND_HEADERS
            svc.spreadsheets.return_value.values.return_value.get.return_value.execute.return_value = {
                "values": [ON_DEMAND_HEADERS]
            }
        else:
            svc.spreadsheets.return_value.values.return_value.get.return_value.execute.return_value = {
                "values": []
            }
        return svc

    def test_writes_header_when_absent(self):
        from bot.sheets_persist import persist_on_demand_summary, ON_DEMAND_SHEET, ON_DEMAND_HEADERS
        svc = self._svc_with_header(header_present=False)
        with patch("parser.google_sheets._svc", svc), \
             patch("parser.google_sheets._append") as mock_append, \
             patch("parser.config.GSHEET_ID", "FAKE_ID"):
            persist_on_demand_summary(["row", "data"])
        # Сначала шапка, затем строка данных
        assert mock_append.call_count == 2
        first, second = mock_append.call_args_list[0].args, mock_append.call_args_list[1].args
        assert first[0] == ON_DEMAND_SHEET and first[1] == [ON_DEMAND_HEADERS]
        assert second[0] == ON_DEMAND_SHEET and second[1] == [["row", "data"]]

    def test_skips_header_when_present(self):
        from bot.sheets_persist import persist_on_demand_summary, ON_DEMAND_SHEET
        svc = self._svc_with_header(header_present=True)
        with patch("parser.google_sheets._svc", svc), \
             patch("parser.google_sheets._append") as mock_append, \
             patch("parser.config.GSHEET_ID", "FAKE_ID"):
            persist_on_demand_summary(["row", "data"])
        assert mock_append.call_count == 1
        assert mock_append.call_args_list[0].args[0] == ON_DEMAND_SHEET
        assert mock_append.call_args_list[0].args[1] == [["row", "data"]]

    def test_svc_get_error_still_appends_header(self):
        from bot.sheets_persist import persist_on_demand_summary, ON_DEMAND_HEADERS
        svc = MagicMock()
        svc.spreadsheets.return_value.values.return_value.get.return_value.execute.side_effect = RuntimeError("no sheet")
        with patch("parser.google_sheets._svc", svc), \
             patch("parser.google_sheets._append") as mock_append, \
             patch("parser.config.GSHEET_ID", "FAKE_ID"):
            persist_on_demand_summary(["row"])
        # Ошибка get → needs_header=True → шапка + строка
        assert mock_append.call_count == 2
        assert mock_append.call_args_list[0].args[1] == [ON_DEMAND_HEADERS]

    def test_append_failure_does_not_raise(self):
        from bot.sheets_persist import persist_on_demand_summary
        svc = self._svc_with_header(header_present=True)
        with patch("parser.google_sheets._svc", svc), \
             patch("parser.google_sheets._append", side_effect=RuntimeError("boom")), \
             patch("parser.config.GSHEET_ID", "FAKE_ID"):
            # не должно выбросить
            persist_on_demand_summary(["row"])


class TestPersistMarketAnalysis:
    def _result(self):
        sale = [_offer("s1", "sale"), _offer("s2", "sale")]
        rent = [_offer("r1", "rent")]
        return SimpleNamespace(
            success=True, address="Москва, Тверская 1", segment="Офисы",
            deal_type="Аренда", area=120.0, median_price_per_sqm=50000.0,
            gap_yearly=6_000_000.0, analogs_count=3, all_analogs=sale + rent,
        )

    def _input(self):
        return SimpleNamespace(normalized_address="Москва, Тверская 1", area=120.0,
                               segment=SimpleNamespace(value="Офисы"))

    def test_builds_correct_summary_row(self):
        from bot.sheets_persist import persist_market_analysis
        captured = {}
        def fake_analogs(offers, source):
            return "uuid-123"
        def fake_summary(row):
            captured["row"] = row
        with patch("bot.sheets_persist.persist_on_demand_analogs", side_effect=fake_analogs), \
             patch("bot.sheets_persist.persist_on_demand_summary", side_effect=fake_summary):
            persist_market_analysis(self._result(), self._input(), user_id=42)
        row = captured["row"]
        assert row[1] == "/market"
        assert row[2] == "Москва, Тверская 1"
        assert row[4] == "Аренда"
        assert row[5] == 120.0
        assert row[8] == 50000.0          # рыночная за м²
        assert row[13] == 6_000_000.0     # ГАП годовой
        assert row[14] == "market"
        assert row[15] == 3               # аналогов всего
        assert row[16] == 2 and row[17] == 1  # продажа / аренда
        assert row[18] == "uuid-123"
        assert row[19] == 42

    def test_never_raises_on_inner_failure(self):
        from bot.sheets_persist import persist_market_analysis
        with patch("bot.sheets_persist.persist_on_demand_analogs", side_effect=RuntimeError("boom")), \
             patch("bot.sheets_persist.persist_on_demand_summary"):
            # persist_market_analysis оборачивает всё в try/except
            persist_market_analysis(self._result(), self._input())


class TestPersistLotEvaluation:
    def _result(self):
        from core.lot_evaluator import Verdict
        sale = [_offer("s1", "sale")]
        rent = [_offer("r1", "rent")]
        return SimpleNamespace(
            success=True, address="Москва, Ленина 50", segment="Офисы",
            deal_type="Покупка", area=150.0, price=25_000_000.0,
            price_per_sqm=166666.0, market_price_per_sqm=200000.0,
            market_deviation_percent=-16.7, annual_yield_percent=18.5,
            capitalization_percent=12.0, payback_years=5.4, gap_yearly=4_500_000.0,
            analogs_count=2, all_analogs=sale + rent, verdict=Verdict.PROFITABLE,
        )

    def _input(self):
        return SimpleNamespace(area=150.0)

    def test_builds_correct_summary_row(self):
        from bot.sheets_persist import persist_lot_evaluation
        from core.lot_evaluator import Verdict
        captured = {}
        with patch("bot.sheets_persist.persist_on_demand_analogs", return_value="uuid-456"), \
             patch("bot.sheets_persist.persist_on_demand_summary", side_effect=lambda r: captured.__setitem__("row", r)):
            persist_lot_evaluation(self._result(), self._input(), user_id=99)
        row = captured["row"]
        assert row[1] == "/evaluate"
        assert row[5] == 150.0
        assert row[6] == 25_000_000.0      # цена
        assert row[9] == -16.7             # отклонение
        assert row[10] == 18.5             # доходность
        assert row[11] == 12.0             # капитализация
        assert row[12] == 5.4              # окупаемость
        assert row[14] == Verdict.PROFITABLE.value  # "ВЫГОДНО"
        assert row[18] == "uuid-456"
        assert row[19] == 99

    def test_verdict_none_safe(self):
        from bot.sheets_persist import persist_lot_evaluation
        res = self._result()
        res.verdict = None
        captured = {}
        with patch("bot.sheets_persist.persist_on_demand_analogs", return_value="u"), \
             patch("bot.sheets_persist.persist_on_demand_summary", side_effect=lambda r: captured.__setitem__("row", r)):
            persist_lot_evaluation(res, self._input())
        # verdict None → пустая строка, не падает
        assert captured["row"][14] == ""


class TestLotEvaluationResultHasAllAnalogs:
    """Дым: LotEvaluationResult имеет поле all_analogs (нужно для /evaluate persist)."""
    def test_default_empty(self):
        from core.lot_evaluator import LotEvaluationResult
        r = LotEvaluationResult(success=True)
        assert r.all_analogs == []


class TestMarketAnalysisResultHasAllAnalogs:
    """Дым: MarketAnalysisResult имеет поле all_analogs (нужно для /market persist)."""
    def test_default_empty(self):
        from core.market_analyzer import MarketAnalysisResult
        r = MarketAnalysisResult(success=True)
        assert r.all_analogs == []


class TestFireAndForget:
    """fire_and_forget удерживает ссылку на таску (фикс GC-футгана)."""
    def test_runs_in_background_and_holds_ref(self):
        from bot.sheets_persist import fire_and_forget, _persist_tasks
        import asyncio

        async def _runner():
            # запускаем fire_and_forget внутри работающего loop
            flag = {"done": False}
            def _work():
                flag["done"] = True
            task = fire_and_forget(_work)
            assert task is not None
            # ссылка удерживается в _persist_tasks
            assert task in _persist_tasks
            await task
            assert flag["done"] is True
            # после завершения ссылка удалена
            assert task not in _persist_tasks

        asyncio.run(_runner())
