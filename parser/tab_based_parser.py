"""Stable offer parsing through one reusable Chrome work tab.

Despite the legacy name, processing is deliberately sequential: Selenium calls
share one driver, so opening batches of tabs added renderer churn without adding
throughput.  State belongs to a CianParserV2 instance and recovery is bounded to
one managed restart per call.
"""
from __future__ import annotations

import logging
import os
import time
from typing import Callable, List, Optional

from selenium.common.exceptions import TimeoutException, WebDriverException

from core.models import Offer

logger = logging.getLogger(__name__)

OFFER_PROCESSING_TIMEOUT = int(os.getenv("CIAN_OFFER_TIMEOUT_SEC", "30"))
BATCH_PROCESSING_TIMEOUT = int(os.getenv("CIAN_BATCH_TIMEOUT_SEC", "120"))
MIN_DRIVER_PAUSE = float(os.getenv("CIAN_DRIVER_PAUSE_SEC", "0.3"))
MIN_FREE_MEMORY_MB = float(os.getenv("CIAN_MIN_FREE_MEMORY_MB", "512"))
MAX_BROWSER_RSS_MB = float(os.getenv("CIAN_MAX_BROWSER_RSS_MB", "1536"))


class ChromeResourcePressureError(RuntimeError):
    """The owned browser cannot safely continue within its resource budget."""


class TabBasedProcessor:
    """Parser-scoped reusable-tab module with bounded recovery."""

    def __init__(self, parser_instance, max_tabs: int = 2):
        self.parser = parser_instance
        self.max_tabs = min(max(1, max_tabs), 2)
        self.main_tab: Optional[str] = None
        self.work_tab: Optional[str] = None

    @property
    def driver(self):
        return self.parser.driver

    @driver.setter
    def driver(self, value) -> None:
        self.parser.driver = value

    def process_offers_with_tabs(
        self,
        offer_urls: List[str],
        lot_uuid: str,
        offer_type: str,
        lot_area: float,
        batch_size: int = 6,
        progress_callback: Optional[Callable[[List[Offer]], None]] = None,
    ) -> List[Offer]:
        del batch_size  # retained for compatibility with existing callers
        logger.info("Reusable-tab processing: %s %s offers", len(offer_urls), offer_type)

        offers: List[Offer] = []
        recovery_used = False
        deadline = time.monotonic() + max(
            BATCH_PROCESSING_TIMEOUT,
            OFFER_PROCESSING_TIMEOUT * max(1, len(offer_urls)),
        )

        try:
            self._check_resource_budget()
            self._bind_current_driver()
            self._open_work_tab()

            index = 0
            while index < len(offer_urls):
                if time.monotonic() >= deadline:
                    logger.warning("Offer processing deadline reached with %s partial offers", len(offers))
                    break

                self._check_resource_budget()

                url = offer_urls[index]
                try:
                    offer = self._parse_url(
                        url,
                        lot_uuid=lot_uuid,
                        offer_type=offer_type,
                        lot_area=lot_area,
                    )
                    if offer is not None:
                        offers.append(offer)
                        if progress_callback:
                            progress_callback(list(offers))
                    index += 1
                except (TimeoutException, WebDriverException, RuntimeError) as exc:
                    if not self._is_session_lost(str(exc)):
                        logger.warning("Skipping offer after browser error: %s", type(exc).__name__)
                        index += 1
                        continue
                    if recovery_used or not self._recover_once():
                        logger.error("Browser session lost after bounded recovery; returning partials")
                        break
                    recovery_used = True
                    # Retry the same URL once on the newly managed generation.
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Skipping offer after parse error: %s", exc)
                    index += 1

                if MIN_DRIVER_PAUSE > 0:
                    time.sleep(MIN_DRIVER_PAUSE)
        finally:
            self._close_work_tab()

        logger.info("Reusable-tab processing completed: %s/%s", len(offers), len(offer_urls))
        return offers

    def _check_resource_budget(self) -> None:
        runtime = getattr(self.parser, "_chrome_runtime", None)
        if runtime is None or not hasattr(runtime, "resource_snapshot"):
            return
        snapshot = runtime.resource_snapshot()
        available = snapshot.get("available_memory_mb")
        browser_rss = snapshot.get("browser_rss_mb")
        if available is not None and available < MIN_FREE_MEMORY_MB:
            raise ChromeResourcePressureError(
                f"available memory {available:.0f}MB below {MIN_FREE_MEMORY_MB:.0f}MB"
            )
        if browser_rss is not None and browser_rss > MAX_BROWSER_RSS_MB:
            raise ChromeResourcePressureError(
                f"browser RSS {browser_rss:.0f}MB above {MAX_BROWSER_RSS_MB:.0f}MB"
            )

    def _bind_current_driver(self) -> None:
        driver = self.driver
        if driver is None:
            raise RuntimeError("browser session is not available")
        self.main_tab = driver.current_window_handle
        self._close_extra_tabs()

    def _open_work_tab(self) -> None:
        driver = self.driver
        driver.execute_script("window.open('about:blank');")
        handles = driver.window_handles
        if len(handles) < 2:
            raise RuntimeError("browser did not create a work tab")
        self.work_tab = next(handle for handle in handles if handle != self.main_tab)

    def _parse_url(
        self,
        url: str,
        *,
        lot_uuid: str,
        offer_type: str,
        lot_area: float,
    ) -> Optional[Offer]:
        driver = self.driver
        if self.work_tab not in driver.window_handles:
            raise RuntimeError("work tab was closed")
        driver.switch_to.window(self.work_tab)
        driver.set_page_load_timeout(OFFER_PROCESSING_TIMEOUT)
        driver.set_script_timeout(min(10, OFFER_PROCESSING_TIMEOUT))
        driver.get(url)
        page_source = driver.page_source or ""
        if len(page_source) <= 1000:
            return None
        return self.parser.extract_offer_data(
            page_source,
            url,
            lot_uuid,
            offer_type,
            lot_area,
        )

    def _recover_once(self) -> bool:
        logger.warning("Recovering managed browser session once")
        if not self.parser.refresh_session(force_recreate=True):
            return False
        self.main_tab = self.driver.current_window_handle
        self.work_tab = None
        self._close_extra_tabs()
        self._open_work_tab()
        return True

    def _close_extra_tabs(self) -> None:
        driver = self.driver
        for handle in list(driver.window_handles):
            if handle == self.main_tab:
                continue
            try:
                driver.switch_to.window(handle)
                driver.close()
            except Exception:  # noqa: BLE001
                logger.debug("Could not close stale work tab", exc_info=True)
        if self.main_tab in driver.window_handles:
            driver.switch_to.window(self.main_tab)

    def _close_work_tab(self) -> None:
        driver = self.driver
        if driver is None:
            return
        try:
            if self.work_tab and self.work_tab in driver.window_handles:
                driver.switch_to.window(self.work_tab)
                driver.close()
            if self.main_tab and self.main_tab in driver.window_handles:
                driver.switch_to.window(self.main_tab)
        except Exception:  # noqa: BLE001
            logger.debug("Could not close reusable work tab", exc_info=True)
        finally:
            self.work_tab = None

    @staticmethod
    def _is_session_lost(message: str) -> bool:
        lowered = (message or "").lower()
        return any(
            marker in lowered
            for marker in (
                "invalid session id",
                "session deleted",
                "chrome not reachable",
                "connection refused",
                "disconnected",
                "no such window",
                "browser process died",
                "chrome crashed",
                "work tab was closed",
                "browser session is not available",
            )
        )


def get_tab_processor(parser_instance) -> TabBasedProcessor:
    """Return processor state owned by this parser, never by the module."""
    processor = getattr(parser_instance, "_tab_processor", None)
    if not isinstance(processor, TabBasedProcessor):
        processor = TabBasedProcessor(parser_instance)
        parser_instance._tab_processor = processor
    else:
        processor.parser = parser_instance
    return processor
