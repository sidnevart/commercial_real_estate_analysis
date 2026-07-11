from types import SimpleNamespace
from pathlib import Path
import pytest


def test_tab_processor_is_scoped_to_each_parser():
    from parser.tab_based_parser import get_tab_processor

    parser_one = SimpleNamespace(driver=object())
    parser_two = SimpleNamespace(driver=object())

    processor_one = get_tab_processor(parser_one)
    processor_two = get_tab_processor(parser_two)

    assert processor_one is get_tab_processor(parser_one)
    assert processor_two is get_tab_processor(parser_two)
    assert processor_one is not processor_two
    assert processor_one.parser is parser_one
    assert processor_two.parser is parser_two
    assert processor_two.driver is parser_two.driver


def test_active_parser_cleanup_never_targets_global_chrome_processes():
    root = Path(__file__).resolve().parents[1]
    source = "\n".join(
        (root / relative).read_text(encoding="utf-8")
        for relative in ("parser/tab_based_parser.py", "parser/cian_parser_v2.py")
    )

    for forbidden in ("pkill", "killall", "os.system"):
        assert forbidden not in source


def test_many_offers_reuse_one_work_tab(monkeypatch):
    from parser import tab_based_parser

    class SwitchTo:
        def __init__(self, driver):
            self.driver = driver

        def window(self, handle):
            self.driver.current = handle

    class FakeDriver:
        def __init__(self):
            self.handles = ["main"]
            self.current = "main"
            self.max_handles = 1
            self.open_count = 0
            self.switch_to = SwitchTo(self)
            self.page_source = "x" * 1500

        @property
        def current_window_handle(self):
            return self.current

        @property
        def window_handles(self):
            return list(self.handles)

        def execute_script(self, _script):
            self.open_count += 1
            self.handles.append(f"work-{self.open_count}")
            self.max_handles = max(self.max_handles, len(self.handles))

        def close(self):
            self.handles.remove(self.current)
            self.current = self.handles[0]

        def set_page_load_timeout(self, _value):
            pass

        def set_script_timeout(self, _value):
            pass

        def get(self, _url):
            pass

    driver = FakeDriver()
    parser = SimpleNamespace(
        driver=driver,
        extract_offer_data=lambda _html, url, *_args: url,
        refresh_session=lambda **_kwargs: False,
    )
    monkeypatch.setattr(tab_based_parser, "MIN_DRIVER_PAUSE", 0)

    offers = tab_based_parser.get_tab_processor(parser).process_offers_with_tabs(
        [f"https://example.test/{index}" for index in range(40)],
        "lot",
        "rent",
        100.0,
    )

    assert len(offers) == 40
    assert driver.open_count == 1
    assert driver.max_handles == 2
    assert driver.window_handles == ["main"]


def test_resource_pressure_is_classified_without_global_cleanup(monkeypatch):
    from parser import tab_based_parser

    runtime = SimpleNamespace(
        resource_snapshot=lambda: {
            "available_memory_mb": 100.0,
            "browser_rss_mb": 2_000.0,
        }
    )
    parser = SimpleNamespace(driver=object(), _chrome_runtime=runtime)
    monkeypatch.setattr(tab_based_parser, "MIN_FREE_MEMORY_MB", 512.0)
    monkeypatch.setattr(tab_based_parser, "MAX_BROWSER_RSS_MB", 1_536.0)

    with pytest.raises(tab_based_parser.ChromeResourcePressureError):
        tab_based_parser.get_tab_processor(parser).process_offers_with_tabs(
            ["https://example.test/1"], "lot", "rent", 100.0
        )
