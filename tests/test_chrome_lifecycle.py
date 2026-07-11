from unittest.mock import patch
import asyncio
import time
from types import SimpleNamespace

import pytest


def test_borrowed_driver_never_restarts_global_chrome_runtime():
    from parser.cian_parser_v2 import CianParserV2

    borrowed_driver = object()
    with patch.object(CianParserV2, "load_static_district_mapping"), patch(
        "parser.chrome_singleton.get_chrome"
    ) as get_chrome:
        parser = CianParserV2(driver=borrowed_driver)
        recovered = parser.refresh_session(force_recreate=True)

    assert recovered is False
    assert parser.driver is borrowed_driver
    get_chrome.assert_not_called()


def test_generation_aware_restart_is_idempotent():
    from parser.chrome_singleton import ChromeSingleton

    chrome = ChromeSingleton()
    chrome._generation = 7
    replacement = object()

    def create_replacement():
        chrome._driver = replacement
        chrome._generation += 1

    with patch.object(chrome, "_kill_driver"), patch.object(
        chrome, "_create_driver", side_effect=create_replacement
    ) as create_driver:
        first = chrome.restart("session lost", expected_generation=7)
        second = chrome.restart("duplicate recovery", expected_generation=7)

    assert first is replacement
    assert second is replacement
    assert chrome.generation == 8
    create_driver.assert_called_once()


@pytest.mark.asyncio
async def test_daily_lot_timeout_is_effective_and_aborts_owned_generation(monkeypatch):
    from parser import main_v2

    class Runtime:
        generation = 4

        def __init__(self):
            self.aborted = []

        def abort_current(self, reason, expected_generation=None):
            self.aborted.append((reason, expected_generation))
            return True

    runtime = Runtime()
    parser = SimpleNamespace(_chrome_runtime=runtime)
    lot = SimpleNamespace(id="lot-timeout")

    def blocking_parse(*_args, **_kwargs):
        time.sleep(0.2)
        return [], []

    monkeypatch.setattr(main_v2, "process_lot_with_smart_pagination", blocking_parse)
    monkeypatch.setattr(main_v2, "LOT_ABORT_GRACE_SEC", 0.01)
    started = time.monotonic()

    with pytest.raises(main_v2.LotProcessingTimeoutError):
        await main_v2.process_lot_with_timeout(lot, parser, timeout=0.01)

    assert time.monotonic() - started < 0.15
    assert runtime.aborted and runtime.aborted[0][1] == 4
