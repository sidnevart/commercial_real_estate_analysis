"""
Тесты Stage 3: ретраи парсера.
- parser.retry.retry (sync + async) — поведение ретраев.
- parser.cian_parser_v2.CianParserV2.get_page_with_driver — ретраит транзитные
  Selenium-исключения (TimeoutException), блокировку возвращает None без ретрая.
"""
import pytest
from unittest.mock import patch, MagicMock, AsyncMock


class TestRetryDecoratorSync:
    def test_retries_then_succeeds(self):
        from parser.retry import retry
        calls = {"n": 0}

        @retry(retries=4, base_delay=0, exceptions=(ValueError,))
        def f():
            calls["n"] += 1
            if calls["n"] < 3:
                raise ValueError("transient")
            return "ok"

        with patch("time.sleep"):
            assert f() == "ok"
        assert calls["n"] == 3

    def test_gives_up_after_retries(self):
        from parser.retry import retry
        calls = {"n": 0}

        @retry(retries=3, base_delay=0, exceptions=(ValueError,))
        def f():
            calls["n"] += 1
            raise ValueError("always")

        with patch("time.sleep"):
            with pytest.raises(ValueError):
                f()
        assert calls["n"] == 3  # ровно retries попыток

    def test_non_listed_exception_not_retried(self):
        from parser.retry import retry
        calls = {"n": 0}

        @retry(retries=5, base_delay=0, exceptions=(ValueError,))
        def f():
            calls["n"] += 1
            raise KeyError("not listed")

        with patch("time.sleep"):
            with pytest.raises(KeyError):
                f()
        assert calls["n"] == 1  # не из списка → без ретрая


class TestRetryDecoratorAsync:
    @pytest.mark.asyncio
    async def test_async_retries_then_succeeds(self):
        from parser.retry import retry
        calls = {"n": 0}

        @retry(retries=4, base_delay=0, exceptions=(ValueError,))
        async def f():
            calls["n"] += 1
            if calls["n"] < 2:
                raise ValueError("transient")
            return "ok"

        with patch("parser.retry.asyncio.sleep", new=AsyncMock()):
            assert await f() == "ok"
        assert calls["n"] == 2

    @pytest.mark.asyncio
    async def test_async_gives_up(self):
        from parser.retry import retry
        calls = {"n": 0}

        @retry(retries=2, base_delay=0, exceptions=(ValueError,))
        async def f():
            calls["n"] += 1
            raise ValueError("always")

        with patch("parser.retry.asyncio.sleep", new=AsyncMock()):
            with pytest.raises(ValueError):
                await f()
        assert calls["n"] == 2


class _FakeDriver:
    """Мок Chrome-драйвера: page_source — свойство, выбрасывает/возвращает значения по очереди."""
    def __init__(self, page_sources):
        self._sources = list(page_sources)
        self.page_source_calls = 0
        self.get_calls = 0

    def get(self, url):
        self.get_calls += 1

    @property
    def page_source(self):
        self.page_source_calls += 1
        v = self._sources.pop(0)
        if isinstance(v, Exception):
            raise v
        return v


class TestGetPageWithDriverRetries:
    def _make_parser(self, driver):
        from parser.cian_parser_v2 import CianParserV2
        return CianParserV2(driver=driver, skip_driver_init=True)

    def test_retries_on_timeout_then_succeeds(self):
        from selenium.common.exceptions import TimeoutException
        driver = _FakeDriver([TimeoutException("t1"), TimeoutException("t2"), "<html>ok</html>"])
        parser = self._make_parser(driver)
        with patch("time.sleep"):
            result = parser.get_page_with_driver(driver, "http://x")
        assert result == "<html>ok</html>"
        assert driver.page_source_calls == 3  # 2 ретрая + успех

    def test_blocking_page_returns_none_no_retry(self):
        driver = _FakeDriver(["доступ заблокирован"])
        parser = self._make_parser(driver)
        with patch("time.sleep"):
            result = parser.get_page_with_driver(driver, "http://x")
        assert result is None
        assert driver.page_source_calls == 1  # блокировка — без ретрая

    def test_non_transient_exception_not_retried(self):
        # RuntimeError — не selenium-исключение, не в списке retry (Timeout, WebDriver).
        # Должно попасть в except Exception → return None, без ретрая.
        driver = _FakeDriver([RuntimeError("non-transient")])
        parser = self._make_parser(driver)
        with patch("time.sleep"):
            result = parser.get_page_with_driver(driver, "http://x")
        assert result is None
        assert driver.page_source_calls == 1