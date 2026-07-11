"""
Chrome Singleton — один Chrome на всё приложение.

Ленивая инициализация: Chrome создаётся при первом вызове get_driver().
Healthcheck, auto-restart при крашах. Прокси через parser.chrome_proxy.py
(MV3 proxy-auth extension / pproxy forwarder), headless=new (CIAN_HEADLESS=true).
"""
from __future__ import annotations

import logging
import os
import random
import shutil
import sys
import tempfile
import threading
import time
import hashlib
from pathlib import Path
from typing import Callable, NoReturn, Optional

import undetected_chromedriver as uc

from parser.config import USE_PROXIES
from parser import proxy_pool, chrome_proxy
from parser.chrome_runtime import detect_chrome_major, should_use_headless

logger = logging.getLogger(__name__)

_MAX_RESTART_ATTEMPTS = 3
_CIAN_BLOCK_MARKERS = (
    "cian_waf_block",
    "подозрительный трафик",
    "вы не робот",
    "подтвердите, что вы не робот",
    # ВНИМАНИЕ: голый "cian-captcha" убран — это код интерсептора
    # window.cianCaptchaInterceptor({enabled:true, iframeUrl:".../cian-captcha-iframe/"}) ,
    # который CIAN встраивает в КАЖДУЮ нормальную страницу (домашняя — 2+ МБ, реальный
    # контент). Интерсептор вставляет iframe капчи только при флагнутом API-вызове, само
    # его присутствие НЕ блок. Реальный челлендж ловим по сильным маркерам ниже.
    "<title>captcha",
    "smartcaptcha.yandexcloud.net",
    "доступ ограничен",
    "доступ заблокирован",
    "access denied",
    "access is blocked",
)


def _cian_block_marker(page_source: str) -> str | None:
    lowered = (page_source or "").lower()
    return next((marker for marker in _CIAN_BLOCK_MARKERS if marker in lowered), None)


def _normal_chrome_ua(chrome_major: Optional[int]) -> str:
    """Обычный User-Agent Chrome БЕЗ подстроки 'HeadlessChrome'.

    В headless-режиме undetected-chromedriver оставляет 'HeadlessChrome' в UA, и
    CIAN WAF блокирует ровно по этому маркеру (страница 'Ошибка - Циан',
    код cian_waf_block). Подставляем нормальный UA под detected-версию Chrome:
    на macOS — macOS-UA, на сервере (Linux) — Windows-UA (наименее подозрительный
    десктоп). Эмпирически этого достаточно — CIAN грузится полностью в headless.
    """
    ver = chrome_major or 149
    plat = "Macintosh; Intel Mac OS X 10_15_7" if sys.platform == "darwin" else "Windows NT 10.0; Win64; x64"
    return (
        f"Mozilla/5.0 ({plat}) AppleWebKit/537.36 (KHTML, like Gecko) "
        f"Chrome/{ver}.0.0.0 Safari/537.36"
    )


# CDP-стелс для headless: убираем navigator.webdriver и фиксируем languages.
# Запускается на каждом новом документе через Page.addScriptToEvaluateOnNewDocument.
_HEADLESS_STEALTH_JS = (
    "Object.defineProperty(navigator,'webdriver',{get:()=>undefined});"
    "Object.defineProperty(navigator,'languages',{get:()=>['ru-RU','ru','en-US','en']});"
    "window.chrome = window.chrome || {runtime:{}};"
)


class CianAccessBlockedError(RuntimeError):
    """CIAN returned a captcha/WAF page instead of a usable browser route."""


class ChromeStartupError(RuntimeError):
    """Chrome could not become ready after all bounded startup attempts."""


def _raise_driver_creation_error(
    last_error: Optional[Exception],
    last_cian_block: Optional[CianAccessBlockedError],
) -> NoReturn:
    if last_cian_block is not None:
        raise CianAccessBlockedError(
            "CIAN заблокировал все проверенные браузерные маршруты; "
            "нужен разрешённый exit IP/сессия или ручное прохождение captcha"
        ) from last_cian_block
    raise ChromeStartupError(
        f"Не удалось создать Chrome за {_MAX_RESTART_ATTEMPTS} попыток"
    ) from last_error


class ChromeSingleton:
    """Один Chrome-инстанс на всё приложение."""

    _instance: Optional[ChromeSingleton] = None
    _lock = threading.Lock()

    def __new__(cls) -> ChromeSingleton:
        with cls._lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._initialized = False
            return cls._instance

    def __init__(self) -> None:
        if self._initialized:
            return
        self._initialized = True
        self._driver: Optional[uc.Chrome] = None
        self._driver_lock = threading.Lock()
        self._profile_dir: Optional[str] = None
        self._persistent_profile = False
        self._restart_count = 0
        self._generation = 0
        self._proxy_cleanup: Optional[Callable[[], None]] = None
        self._current_proxy: Optional[dict] = None
        self._owned_pids: set[int] = set()
        self._proxy_pool = proxy_pool.get_cian_pool()
        workspace_hash = hashlib.sha256(os.getcwd().encode("utf-8")).hexdigest()[:10]
        uid = getattr(os, "getuid", lambda: 0)()
        default_runtime_dir = Path(tempfile.gettempdir()) / f"cian-runtime-{uid}-{workspace_hash}"
        self._runtime_dir = str(
            Path(os.getenv("CIAN_RUNTIME_DIR", str(default_runtime_dir))).expanduser().resolve()
        )
        Path(self._runtime_dir).mkdir(parents=True, mode=0o700, exist_ok=True)
        logger.info("🏗️ ChromeSingleton создан (driver будет создан при первом запросе)")

    # ── helpers ──────────────────────────────────────────────────────────

    @staticmethod
    def _detect_chrome_version() -> Optional[int]:
        """Определить major-версию установленного Google Chrome."""
        return detect_chrome_major()

    # ── public API ──────────────────────────────────────────────────────

    def get_driver(self) -> uc.Chrome:
        """Вернуть живой Chrome driver. Создаёт при первом вызове."""
        with self._driver_lock:
            if self._driver and self._is_alive():
                return self._driver
            logger.info("🔄 Chrome driver отсутствует или мёртв — (пере)создаём...")
            try:
                self._create_driver()
            except (PermissionError, OSError) as e:
                # Предстартовая подготовка (очистка zombie, профиль, temp-файлы)
                # может упасть на permission/OS-ошибке (напр. psutil в macOS sandbox).
                # Классифицируем как ChromeStartupError, чтобы верхний слой
                # historical-fallback сработал, а не молчаливо выродилось в «0 аналогов».
                raise ChromeStartupError(f"Не удалось подготовить Chrome: {e}") from e
            return self._driver

    @property
    def generation(self) -> int:
        """Monotonic identity of the currently managed browser generation."""
        return self._generation

    def restart(
        self,
        reason: str = "",
        ban_proxy: bool = False,
        expected_generation: Optional[int] = None,
    ) -> uc.Chrome:
        """Принудительный перезапуск Chrome (например, при captcha/блоке прокси).

        ban_proxy=True — пометить текущий прокси как забаненный (не выдаётся до
        исчерпания пула), чтобы новый драйвер взял другой прокси.
        """
        with self._driver_lock:
            if (
                expected_generation is not None
                and expected_generation != self._generation
                and self._driver is not None
            ):
                logger.info(
                    "Chrome generation already changed (%s -> %s); reuse current driver",
                    expected_generation,
                    self._generation,
                )
                return self._driver
            logger.warning(f"🔄 Перезапуск Chrome: {reason}")
            if ban_proxy and self._current_proxy:
                try:
                    self._proxy_pool.mark_banned(self._current_proxy)
                except Exception:
                    pass
            self._kill_driver()
            self._create_driver()
            return self._driver

    def abort_current(
        self,
        reason: str = "",
        expected_generation: Optional[int] = None,
    ) -> bool:
        """Stop only the captured generation without creating another browser."""
        with self._driver_lock:
            if (
                expected_generation is not None
                and expected_generation != self._generation
            ):
                return False
            logger.warning("Aborting Chrome generation %s: %s", self._generation, reason)
            self._kill_driver()
            self._generation += 1
            return True

    def quit(self) -> None:
        """Завершить Chrome (при остановке бота)."""
        with self._driver_lock:
            self._kill_driver()
            logger.info("🛑 Chrome остановлен")

    def resource_snapshot(self) -> dict[str, Optional[float]]:
        """Return host availability and RSS for this runtime's PID tree only."""
        try:
            import psutil

            available_mb = psutil.virtual_memory().available / (1024 ** 2)
            rss = 0
            seen: set[int] = set()
            for pid in list(self._owned_pids):
                try:
                    root = psutil.Process(pid)
                    for proc in [root, *root.children(recursive=True)]:
                        if proc.pid in seen:
                            continue
                        seen.add(proc.pid)
                        rss += proc.memory_info().rss
                except (psutil.NoSuchProcess, psutil.AccessDenied, PermissionError):
                    continue
            return {
                "available_memory_mb": available_mb,
                "browser_rss_mb": rss / (1024 ** 2),
            }
        except (ImportError, OSError, PermissionError):
            return {"available_memory_mb": None, "browser_rss_mb": None}

    # ── internal ────────────────────────────────────────────────────────

    def _is_alive(self) -> bool:
        """Проверить что Chrome жив."""
        try:
            _ = self._driver.window_handles
            return True
        except Exception:
            return False

    def _kill_driver(self) -> None:
        """Безопасно остановить driver."""
        owned_pids = set(self._owned_pids)
        # Сначала освободить прокси-ресурсы (temp-extension / pproxy-процесс)
        if self._proxy_cleanup:
            try:
                self._proxy_cleanup()
            except Exception:
                pass
            self._proxy_cleanup = None
        # Вернуть прокси в пул (drop) — чтобы ротация была осмысленной
        if self._current_proxy:
            try:
                self._proxy_pool.drop(self._current_proxy)
            except Exception:
                pass
            self._current_proxy = None
        if self._driver:
            try:
                self._driver.quit()
            except Exception:
                pass
            self._driver = None
        self._reap_owned_processes(owned_pids)
        self._owned_pids.clear()
        profile_dir = self._profile_dir
        if profile_dir and not self._persistent_profile and os.path.isdir(profile_dir):
            try:
                shutil.rmtree(profile_dir, ignore_errors=True)
            except Exception:
                pass
        self._profile_dir = None
        self._persistent_profile = False
        self._cleanup_zombie_chrome(profile_dir)

    @staticmethod
    def _reap_owned_processes(pids: set[int]) -> None:
        """Terminate only snapshotted process roots and their descendants."""
        if not pids:
            return
        try:
            import psutil

            processes = []
            seen: set[int] = set()
            for pid in pids:
                try:
                    root = psutil.Process(pid)
                    for proc in [*root.children(recursive=True), root]:
                        if proc.pid not in seen:
                            processes.append(proc)
                            seen.add(proc.pid)
                except (psutil.NoSuchProcess, psutil.AccessDenied, PermissionError):
                    continue
            for proc in processes:
                try:
                    proc.terminate()
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            _, alive = psutil.wait_procs(processes, timeout=3)
            for proc in alive:
                try:
                    proc.kill()
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
        except (ImportError, OSError, PermissionError):
            return

    def _cleanup_zombie_chrome(self, profile_dir: Optional[str] = None) -> None:
        """Убить зависшие chrome-процессы (best-effort).

        Перечисление процессов — косметика очистки, а не требование корректности:
        если прав на него нет (macOS sandbox, sysctl PermissionError), просто
        пропускаем, не роняя создание Chrome и не маскируя это под «0 аналогов».
        """
        try:
            import psutil

            killed = 0
            for proc in psutil.process_iter(["pid", "name", "cmdline"]):
                try:
                    name = (proc.info["name"] or "").lower()
                    if "chrome" in name and profile_dir:
                        cmdline = " ".join(proc.info["cmdline"] or [])
                        if profile_dir in cmdline:
                            proc.kill()
                            killed += 1
                except (psutil.NoSuchProcess, psutil.AccessDenied, PermissionError):
                    pass
            if killed:
                logger.info(f"🔫 Убито {killed} zombie chrome процессов")
                time.sleep(2)
        except ImportError:
            pass
        except (PermissionError, OSError) as e:
            logger.debug(
                "zombie-cleanup пропущен: нет прав на перечисление процессов (%s)", e
            )

    def _cleanup_temp_files(self) -> None:
        """Remove stale profiles contained by this runtime directory only."""
        runtime_root = Path(self._runtime_dir).resolve()
        runtime_root.mkdir(parents=True, mode=0o700, exist_ok=True)
        for path in runtime_root.glob("profile-*"):
            try:
                resolved = path.resolve()
                if resolved.parent != runtime_root:
                    continue
                if self._profile_dir and resolved == Path(self._profile_dir).resolve():
                    continue
                if resolved.is_dir():
                    shutil.rmtree(resolved, ignore_errors=True)
                elif resolved.is_file():
                    resolved.unlink(missing_ok=True)
            except (OSError, RuntimeError):
                logger.debug("Could not remove stale owned profile %s", path)

    def _create_driver(self) -> None:
        """Создать новый Chrome driver (1:1 из старого проекта)."""
        self._kill_driver()
        self._cleanup_temp_files()

        configured_profile = os.environ.get("CIAN_CHROME_PROFILE_DIR", "").strip()
        if configured_profile:
            self._profile_dir = os.path.abspath(os.path.expanduser(configured_profile))
            os.makedirs(self._profile_dir, mode=0o700, exist_ok=True)
            self._persistent_profile = True
        else:
            self._profile_dir = str(
                Path(self._runtime_dir)
                / f"profile-{int(time.time())}-{random.randint(10000, 99999)}"
            )
            self._persistent_profile = False

        requested_headless = os.environ.get("CIAN_HEADLESS", "false").lower() != "false"
        use_headless = should_use_headless()
        # По умолчанию: НЕ headless, используем Xvfb (виртуальный дисплей)
        # Xvfb запускается через systemd или вручную: Xvfb :99 -ac -screen 0 1920x1080x24
        # Chrome в Xvfb не детектируется как headless — обходит капчу CIAN

        # ── env-переменные для виртуального дисплея ──
        os.environ["CHROME_LOG_FILE"] = "/dev/null"
        if not use_headless and sys.platform != "darwin":
            os.environ["DISPLAY"] = os.environ.get("DISPLAY", ":99")
        os.environ["XVFB_WHD"] = "1920x1080x24"
        # НЕ ставим CHROME_HEADLESS=1 — используем Xvfb
        if not requested_headless and use_headless:
            logger.warning("⚠️ Xvfb/display не найден — переключаем Chrome на headless=new")

        chrome_major = self._detect_chrome_version()
        logger.info(f"🔍 Версия Chrome: {chrome_major or 'auto'}")
        last_error: Optional[Exception] = None
        last_cian_block: Optional[CianAccessBlockedError] = None

        for attempt in range(1, _MAX_RESTART_ATTEMPTS + 1):
            try:
                logger.info(
                    f"🔧 Создание Chrome (попытка {attempt}/{_MAX_RESTART_ATTEMPTS})"
                )

                opts = uc.ChromeOptions()

                # НЕ добавляем --headless вручную!
                # undetected-chromedriver сам управляет headless через параметр headless=
                # Ручное --headless — это старый headless, легко детектится

                # ── Минимальные флаги для серверного окружения ──
                opts.add_argument("--no-sandbox")
                opts.add_argument("--disable-dev-shm-usage")
                opts.add_argument("--disable-gpu")
                opts.add_argument("--disable-extensions")
                opts.add_argument("--disable-plugins")
                # НЕ используем --disable-javascript — CIAN показывает Captcha!
                # НЕ используем --disable-images — маркер бота
                # Фиксированный user-agent нужен ТОЛЬКО в headless: UC оставляет
                # 'HeadlessChrome' в UA, и CIAN WAF блокирует по нему (см. _normal_chrome_ua).
                if use_headless:
                    opts.add_argument(f"--user-agent={_normal_chrome_ua(chrome_major)}")
                opts.add_argument("--ignore-certificate-errors")
                opts.add_argument("--ignore-ssl-errors")
                opts.add_argument("--disable-background-timer-throttling")
                opts.add_argument("--disable-renderer-backgrounding")
                opts.add_argument("--disable-backgrounding-occluded-windows")
                opts.add_argument("--disable-ipc-flooding-protection")
                opts.add_argument("--disable-background-networking")
                opts.add_argument("--disable-default-apps")
                opts.add_argument("--disable-sync")
                opts.add_argument("--disable-component-update")
                opts.add_argument("--no-first-run")
                opts.add_argument("--no-default-browser-check")
                opts.add_argument("--disable-logging")
                opts.add_argument("--log-level=3")
                opts.add_argument("--disable-hang-monitor")
                opts.add_argument("--disable-popup-blocking")
                opts.add_argument("--disable-prompt-on-repost")
                opts.add_argument("--disable-domain-reliability")
                opts.add_argument(
                    "--disable-component-extensions-with-background-pages"
                )
                opts.add_argument(f"--user-data-dir={self._profile_dir}")
                opts.add_argument("--disable-blink-features=AutomationControlled")
                opts.add_argument("--window-size=1920,1080")
                # НЕ используем --single-process и --no-zygote:
                # Chrome 145 крашится на cian.ru в single-process mode

                opts.page_load_strategy = "eager"

                # ── Прокси: применяем до создания драйвера (MV3 extension / pproxy forwarder) ──
                if USE_PROXIES:
                    p = self._proxy_pool.get_raw()
                    if not p:
                        raise RuntimeError("USE_PROXIES включён, но рабочий пул прокси пуст")
                    opts, cleanup = chrome_proxy.apply_proxy_to_options(opts, p)
                    self._proxy_cleanup = cleanup
                    self._current_proxy = p

                # ── Performance logging для CDP Network events (нужен для map API) ──
                # Reactor в UC читает события через driver.get_log("performance")
                # Без этого add_cdp_listener("Network.responseReceived") не работает
                opts.set_capability("goog:loggingPrefs", {"performance": "ALL"})

                # version_main — передаём обнаруженную версию
                # headless — только если явно включен через CIAN_HEADLESS=true
                # По умолчанию: False (Xvfb), это обходит капчу CIAN
                driver_kwargs = dict(
                    options=opts,
                    version_main=chrome_major,
                    keep_alive=True,
                    enable_cdp_events=True,  # нужен для add_cdp_listener (map API перехват)
                    service_args=[
                        "--verbose",
                        f"--log-path={Path(self._runtime_dir) / 'chromedriver.log'}",
                        "--whitelisted-ips=",
                    ],
                )
                if use_headless:
                    # Новый headless ('new'): менее детектимый + грузит unpacked extensions
                    # (нужно для прокси-MV3-extension). Старый True даёт детектимый --headless.
                    driver_kwargs["headless"] = "new"

                driver = uc.Chrome(**driver_kwargs)
                service_process = getattr(getattr(driver, "service", None), "process", None)
                service_pid = getattr(service_process, "pid", None)
                browser_pid = getattr(driver, "browser_pid", None)
                self._owned_pids = {
                    int(pid) for pid in (service_pid, browser_pid) if pid
                }

                # В headless дополнительно закрепляем нормальный UA и стелс через CDP
                # (на каждом новом документе), чтобы CIAN WAF не детектил headless.
                if use_headless:
                    try:
                        driver.execute_cdp_cmd(
                            "Page.addScriptToEvaluateOnNewDocument",
                            {"source": _HEADLESS_STEALTH_JS},
                        )
                        driver.execute_cdp_cmd(
                            "Network.setUserAgentOverride",
                            {"userAgent": _normal_chrome_ua(chrome_major)},
                        )
                    except Exception as e:
                        logger.warning("headless stealth CDP не применился: %s", e)

                # Таймауты как в старом проекте (120s / 30s)
                driver.set_page_load_timeout(120)
                driver.implicitly_wait(30)

                logger.info("✅ Драйвер создан, начинаем тестирование...")

                # ── Warm-up: проверяем браузер, маршрут и CIAN отдельно ──
                handles = driver.window_handles
                logger.info(f"📱 Найдено {len(handles)} окон")

                ip_url = "https://api.ipify.org?format=json"
                logger.info("🔌 Проверка фактического маршрута: %s", ip_url)
                driver.get(ip_url)
                time.sleep(2)
                current_url = driver.current_url
                ip_source = driver.page_source or ""
                import re
                ip_match = re.search(r'"ip"\s*:\s*"([0-9a-fA-F:.]+)"', ip_source)
                if not ip_match:
                    raise RuntimeError(
                        f"Не удалось подтвердить сетевой маршрут Chrome: URL={current_url}, {ip_source[:160]}"
                    )
                logger.info("✅ Exit IP Chrome: %s", ip_match.group(1))

                # Warm-up на cian.ru (как в старом проекте)
                logger.info("🔧 Тест CIAN...")
                driver.get("https://www.cian.ru/")
                time.sleep(5)

                cian_source = driver.page_source or ""
                cian_lower = cian_source.lower()
                if not cian_source.strip() or "cian" not in cian_lower:
                    raise RuntimeError(
                        f"CIAN загрузился некорректно (размер={len(cian_source)})"
                    )
                block_marker = _cian_block_marker(cian_source)
                if block_marker:
                    raise CianAccessBlockedError(
                        f"CIAN заблокировал браузерный маршрут (маркер={block_marker})"
                    )
                if any(marker in cian_lower for marker in (
                    "proxy authentication required", "err_proxy", "407 proxy"
                )):
                    raise RuntimeError("CIAN вернул ошибку прокси")
                logger.info("✅ CIAN загружен успешно (HTML=%s)", len(cian_source))

                self._first_tab = driver.current_window_handle
                logger.info(f"📱 Главная вкладка: {self._first_tab}")

                self._driver = driver
                self._generation += 1
                self._restart_count += 1
                logger.info(
                    f"✅ Chrome singleton готов (запуск #{self._restart_count})"
                )
                return

            except Exception as e:
                last_error = e
                if isinstance(e, CianAccessBlockedError):
                    last_cian_block = e
                logger.error(
                    f"❌ Попытка {attempt}/{_MAX_RESTART_ATTEMPTS} не удалась: {e}"
                )
                if self._current_proxy:
                    try:
                        self._proxy_pool.mark_banned(self._current_proxy)
                    except Exception:
                        pass
                # Пытаемся завершить сломанный driver
                try:
                    driver.quit()  # noqa
                except Exception:
                    pass
                self._kill_driver()
                if attempt < _MAX_RESTART_ATTEMPTS:
                    logger.info("🔄 Повторная попытка через 10 секунд...")
                    time.sleep(10)

        _raise_driver_creation_error(last_error, last_cian_block)


# ── Глобальный экземпляр ──────────────────────────────────────────────────

_singleton: Optional[ChromeSingleton] = None


def get_chrome() -> ChromeSingleton:
    """Получить глобальный ChromeSingleton."""
    global _singleton
    if _singleton is None:
        _singleton = ChromeSingleton()
    return _singleton
