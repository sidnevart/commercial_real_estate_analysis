"""
On-demand CIAN analog search.

Архитектура:
  1. SQLite кэш (OffersCache, TTL 24 часа) → мгновенный ответ
  2. Live-парсинг CIAN через ChromeSingleton → один Chrome на всё приложение

Workflow:
  search_analogs_live()
    → OffersCache.get_cached_offers()  (если свежий кэш — сразу возвращаем)
    → _live_search_sync()              (если нет — запускаем через executor)
      → ChromeSingleton.get_driver()   (один Chrome, переиспользуем)
      → CianParserV2(driver=...)       (не создаёт свой Chrome)
      → парсим страницу поиска + офферы
      → OffersCache.cache_offers()     (сохраняем в SQLite)
      → _append_offers_to_csv()        (для совместимости)
    → Возвращаем результат
"""

from __future__ import annotations

import asyncio
import csv
import logging
import math
import os
import random
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from core.config import CONFIG
from core.models import Offer

logger = logging.getLogger(__name__)


class LiveSearchTimeoutError(RuntimeError):
    """Live CIAN exhausted its time budget without a recoverable cache result."""


# ─── Конфиг ──────────────────────────────────────────────────────────────────

# Таймаут live-поиска (секунды)
LIVE_SEARCH_TIMEOUT = CONFIG.get("live_search_timeout_sec", 300)

# TTL live-кэша (часы)
LIVE_CACHE_HOURS = int(CONFIG.get("live_search_cache_hours", 6))

# После таймаута коротко ждём записи, которые может дописать фоновый executor.
LIVE_TIMEOUT_CACHE_WAIT_SEC = int(CONFIG.get("live_timeout_cache_wait_sec", 45))
LIVE_TIMEOUT_CACHE_POLL_SEC = float(CONFIG.get("live_timeout_cache_poll_sec", 3))

# Максимум офферов за один live-поиск (на тип)
LIVE_MAX_OFFERS = CONFIG.get("live_search_max_offers", 50)

# Максимум страниц CIAN за один live-поиск (на тип)
LIVE_MAX_PAGES = CONFIG.get("live_search_max_pages", 5)
LIVE_PAGE1_LINKS_ENOUGH = int(CONFIG.get("live_search_page1_links_enough", 20))
LIVE_MO_FALLBACK_PAGE1_ONLY = bool(CONFIG.get("live_search_mo_fallback_page1_only", True))
LIVE_PAGE1_ONLY_SEGMENT_KEYS = {"office", "retail"}
LIVE_ONLY_MODE = bool(CONFIG.get("analog_search_live_only", True))
LIVE_FALLBACK_BUDGET_SEC = float(CONFIG.get("live_fallback_budget_sec", 90))
LIVE_ABORT_GRACE_SEC = float(os.environ.get("CIAN_ABORT_GRACE_SEC", "10"))

# Sparse-сегменты: склады, производство, земля — редкие, требуют расширенного поиска
SPARSE_SEGMENT_KEYS = {"warehouse", "industrial", "land"}

# Cross-segment fallback chain: если по сегменту 0 результатов,
# пробуем смежные категории (live-поиск).
CROSS_SEGMENT_CHAIN: dict[str, tuple[str, ...]] = {
    "warehouse": ("industrial", "building"),
    "industrial": ("warehouse", "building"),
    "building": ("warehouse", "industrial"),
    "land": ("building",),
}

# Режим поиска: "both" (map+list merge) | "list_only" (только cat.php) | "map_only" (только CIAN map API)
# Переопределяется через env CIAN_SEARCH_MODE или config.yaml cian_search_mode.
import os as _os
CIAN_SEARCH_MODE = _os.environ.get(
    "CIAN_SEARCH_MODE",
    str(CONFIG.get("cian_search_mode", "both"))
).lower()

# Один executor для Selenium (CianParserV2 — синхронный)
_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="live_cian")


def shutdown_live_search_executor(*, wait: bool = True) -> None:
    """Stop the process-owned live-search worker during CLI/test shutdown."""
    _executor.shutdown(wait=wait, cancel_futures=True)

# Пути к CSV-кэшу
_CSV_SALE = Path(__file__).parent.parent / "cian_sale_all.csv"
_CSV_RENT = Path(__file__).parent.parent / "cian_rent_all.csv"

# Глобальный OffersCache — лениво
_offers_cache = None


def _get_offers_cache():
    """Lazy init OffersCache singleton."""
    global _offers_cache
    if _offers_cache is None:
        from parser.offers_cache import OffersCache
        _offers_cache = OffersCache(db_path="data/offers_cache.db")
        logger.info("💾 OffersCache инициализирован (data/offers_cache.db)")
    return _offers_cache


# ──────────────────────────────────────────────────────────────────────────────
#   Утилиты
# ──────────────────────────────────────────────────────────────────────────────

def is_live_search_enabled() -> bool:
    """Проверяет feature-flag live_analog_search."""
    return bool(CONFIG.get("live_analog_search", False))


def _area_bucket(area: float) -> int:
    """Округляем площадь до ближайших 50 м² для ключа кэша."""
    return max(50, (int(area) // 50) * 50)


def _calculate_distance_km(
    lon1: float, lat1: float,
    lon2: float, lat2: float,
) -> float:
    """Haversine формула."""
    try:
        R = 6371.0
        dlat = math.radians(lat2 - lat1)
        dlon = math.radians(lon2 - lon1)
        a = (math.sin(dlat / 2) ** 2
             + math.cos(math.radians(lat1))
             * math.cos(math.radians(lat2))
             * math.sin(dlon / 2) ** 2)
        return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    except Exception:
        return 999.0


def _geocode_offer_address(address: str) -> Optional[Tuple[float, float]]:
    """
    Геокодирует адрес аналога синхронно через существующий GeocoderService.

    Возвращает координаты в формате (lon, lat), чтобы не менять остальной код live-поиска.
    """
    try:
        from core.geocoder import geocoder_service

        async def _resolve() -> Optional[Tuple[float, float]]:
            return await geocoder_service.geocode_address_for_distance(address)

        try:
            coords = asyncio.run(_resolve())
        except RuntimeError:
            # Резервный путь для редких случаев, когда внутри потока уже есть loop.
            loop = asyncio.new_event_loop()
            try:
                coords = loop.run_until_complete(_resolve())
            finally:
                loop.close()

        if coords:
            lat, lon = coords
            return (lon, lat)
    except Exception as e:
        logger.debug("Не удалось синхронно геокодировать '%s': %s", address, e)
    return None


# ──────────────────────────────────────────────────────────────────────────────
#   Сохранение в CSV (для совместимости с Tier-1)
# ──────────────────────────────────────────────────────────────────────────────

_CSV_FIELDNAMES = [
    "№", "Адрес", "Район", "Площадь, м²", "Цена за м²",
    "Общая стоимость, ₽", "Расстояние, км", "Ссылка", "UUID лота", "ID объявления", "Сегмент",
]


def _offer_to_csv_row(offer: Offer, row_num: int) -> dict[str, str]:
    price_per_sqm = getattr(offer, "price_per_sqm", 0) or (
        offer.price / offer.area if offer.area > 0 else 0
    )
    distance = getattr(offer, "distance_to_lot", 0.0) or 0.0
    return {
        "№": str(row_num),
        "Адрес": offer.address,
        "Район": getattr(offer, "district", ""),
        "Площадь, м²": f"{offer.area:,.1f} м²",
        "Цена за м²": f"{price_per_sqm:,.0f}₽",
        "Общая стоимость, ₽": f"{offer.price:,.0f}₽",
        "Расстояние, км": f"{distance:.1f} км",
        "Ссылка": offer.url or "",
        "UUID лота": getattr(offer, "lot_uuid", ""),
        "ID объявления": str(getattr(offer, "id", "") or "").strip(),
        "Сегмент": getattr(offer, "segment_key", "") or "",
    }


def _append_offers_to_csv(offers: List[Offer], csv_path: Path) -> None:
    """Upsert аналогов в CSV: live-данные должны лечить stale строки по тому же ID."""
    if not offers:
        return
    try:
        rows: List[dict[str, str]] = []
        index_by_id: dict[str, int] = {}

        if csv_path.exists():
            with open(csv_path, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                rows = list(reader)
            for idx, row in enumerate(rows):
                eid = row.get("ID объявления", "").strip()
                if eid:
                    index_by_id[eid] = idx

        appended = 0
        updated = 0
        for offer in offers:
            oid = str(offer.id).strip()
            if oid and oid in index_by_id:
                row_idx = index_by_id[oid]
                rows[row_idx] = _offer_to_csv_row(offer, row_idx + 1)
                updated += 1
                continue

            rows.append(_offer_to_csv_row(offer, len(rows) + 1))
            if oid:
                index_by_id[oid] = len(rows) - 1
            appended += 1

        if rows:
            for idx, row in enumerate(rows, start=1):
                row["№"] = str(idx)

            with open(csv_path, "w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=_CSV_FIELDNAMES)
                writer.writeheader()
                writer.writerows(rows)
            logger.info(
                "💾 CSV upsert %s: обновлено=%s, добавлено=%s",
                csv_path.name,
                updated,
                appended,
            )
    except Exception as e:
        logger.warning(f"Не удалось сохранить аналоги в CSV: {e}")


def _persist_partial_type_results(
    address: str,
    area: float,
    offer_type: str,
    offers: List[Offer],
    *,
    segment_key: str,
) -> None:
    """
    Сохраняет промежуточный результат live-поиска в SQLite, чтобы timeout path
    мог подобрать уже распарсенные офферы из кэша.
    """
    if not offers:
        return
    try:
        cache = _get_offers_cache()
        cache.cache_offers(
            address,
            area,
            offer_type,
            offers,
            cache_hours=LIVE_CACHE_HOURS,
            segment_key=segment_key,
        )
        logger.info(
            "💾 Partial live cache: %s %s офферов (сегмент='%s')",
            offer_type,
            len(offers),
            segment_key,
        )
    except Exception as e:
        logger.warning("⚠️ Не удалось сохранить partial live cache: %s", e)


def _should_skip_mo_fallback_pagination(*, segment_key: str, fallback_name: str, page1_count: int) -> bool:
    return (
        LIVE_MO_FALLBACK_PAGE1_ONLY
        and fallback_name in {"mo_region", "mo_region_no_area"}
        and page1_count >= LIVE_PAGE1_LINKS_ENOUGH
        and str(segment_key or "").strip().lower() in LIVE_PAGE1_ONLY_SEGMENT_KEYS
    )


def _build_search_map_url(search_url: str, lot_coords: Optional[Tuple[float, float]]) -> str:
    if not search_url:
        return ""
    if not lot_coords:
        return search_url
    try:
        from urllib.parse import urlparse, parse_qsl, urlencode, urlunparse

        lon, lat = lot_coords
        parsed = urlparse(search_url)
        query = dict(parse_qsl(parsed.query, keep_blank_values=True))
        query["center"] = f"{lat},{lon}"
        query["zoom"] = query.get("zoom", "15")
        map_path = "/map/"
        return urlunparse(
            (
                parsed.scheme,
                parsed.netloc,
                map_path,
                "",
                urlencode(query, doseq=True),
                "",
            )
        )
    except Exception:
        return search_url


# ──────────────────────────────────────────────────────────────────────────────
#   Синхронная часть (запускается в executor)
# ──────────────────────────────────────────────────────────────────────────────

def _live_search_sync(
    address: str,
    area: float,
    district: str,
    city: str,
    segment_key: str,
    lot_coords: Optional[Tuple[float, float]],
    max_offers: int,
    offer_types: Tuple[str, ...],
    search_mode_override: str = None,
) -> Tuple[List[Offer], List[Offer]]:
    """
    Синхронный live-поиск CIAN. Запускается в ThreadPoolExecutor.

    Использует ChromeSingleton (один Chrome на приложение) и
    CianParserV2 без собственного driver.
    """
    from parser.chrome_singleton import CianAccessBlockedError, get_chrome
    from parser.cian_parser_v2 import CianParserV2

    location_part = (district or city or "search").lower().replace(' ', '_')
    synthetic_uuid = f"live_{location_part}_{_area_bucket(area)}"

    # Получаем Chrome singleton (или создаём при первом вызове)
    chrome = get_chrome()
    driver = chrome.get_driver()

    # Создаём парсер БЕЗ собственного Chrome — передаём shared driver
    parser = CianParserV2(driver=driver)

    try:
        logger.info(
            f"🔴 LIVE CIAN search: адрес='{address}', "
            f"район='{district}', город='{city}', сегмент='{segment_key}', площадь={area} м²"
        )

        # Извлекаем район/город из нормализованного адреса
        parser_district, parser_city = parser.extract_district_and_city(address)
        parser_street = parser.extract_street_name(address)

        effective_district = parser_district or district.lower().strip()
        effective_city = parser_city or city.lower().strip() or "москва"
        effective_street = parser_street or ""

        # Радиус для map API: sparse сегменты в МО используют расширенный радиус
        default_radius = float(CONFIG.get("area_search_radius", 5.0))
        sparse_mo_radius = float(CONFIG.get("mo_sparse_radius_fallback_km", 20.0))
        if segment_key in SPARSE_SEGMENT_KEYS and effective_city in parser.mo_cities:
            effective_radius_km = sparse_mo_radius
        else:
            effective_radius_km = default_radius

        logger.info(
            f"📍 Live search: район='{effective_district}', город='{effective_city}', "
            f"улица='{effective_street}', radius={effective_radius_km}км"
        )

        if effective_city == "москва" and not effective_district and not effective_street:
            if not lot_coords:
                logger.warning("⛔ Нет ни района, ни улицы, ни координат для Москвы — live search невозможен")
                return [], []
            logger.warning(
                "⚠️ Москва без района/улицы, но есть координаты — поиск только через map API"
            )

        sale_offers: List[Offer] = []
        rent_offers: List[Offer] = []

        requested_offer_types = tuple(
            offer_type for offer_type in offer_types
            if offer_type in {"sale", "rent"}
        ) or ("sale", "rent")

        # Определяем режим поиска: переданный override или глобальная константа
        _mode = (search_mode_override or CIAN_SEARCH_MODE).lower()
        use_list = _mode in ("both", "list_only")
        use_map = _mode in ("both", "map_only")

        for offer_type in requested_offer_types:
            try:
                # ── cat.php / list режим ──────────────────────────────────
                list_offers: List[Offer] = []
                if use_list:
                    list_offers = _search_one_type(
                        parser, driver, chrome, address, offer_type, effective_district,
                        effective_city, effective_street, area, synthetic_uuid, max_offers, segment_key, lot_coords,
                    )

                # ── Map API режим ─────────────────────────────────────────
                # Берём СВЕЖИЙ driver из singleton: _search_one_type мог его перезапустить
                map_offers: List[Offer] = []
                if use_map and lot_coords:
                    from parser.cian_map_search import MOSCOW_REGION_ID, MOSCOW_OBLAST_REGION_ID
                    _map_region_id = MOSCOW_OBLAST_REGION_ID if effective_city in parser.mo_cities else MOSCOW_REGION_ID
                    map_offers = _search_via_map(
                        chrome.get_driver(), lot_coords, offer_type, segment_key, area,
                        radius_km=effective_radius_km,
                        region_id=_map_region_id,
                    )

                # Структурный лог для production-метрики MAP_HIT
                logger.info(
                    "📡 MAP_HIT mode=%s offer_type=%s map=%d list=%d coords=%s segment=%s",
                    _mode, offer_type, len(map_offers), len(list_offers),
                    "yes" if lot_coords else "no", segment_key,
                )
                if map_offers:
                    logger.info(
                        "🗺️ Map API: %d офферов (%s), cat.php: %d",
                        len(map_offers), offer_type, len(list_offers),
                    )

                offers = _merge_list_and_map_offers(list_offers, map_offers)

                if offer_type == "sale":
                    sale_offers.extend(offers)
                else:
                    rent_offers.extend(offers)
            except CianAccessBlockedError:
                raise
            except Exception as e:
                logger.exception(f"❌ Ошибка поиска {offer_type}: {e}")

            # Пауза между типами
            time.sleep(random.uniform(2, 5))

        # Вычисляем расстояния
        if lot_coords:
            _compute_distances(sale_offers + rent_offers, lot_coords)

        logger.info(
            f"✅ Live search: {len(sale_offers)} продажа, {len(rent_offers)} аренда"
        )

        # Сохраняем в SQLite-кэш всегда (независимо от LIVE_ONLY_MODE).
        # LIVE_ONLY_MODE исторически означал «не читать устаревший кэш», но не «не писать».
        # Запись в кэш нужна для recovery при следующем таймауте и для дедупликации запросов.
        cache = _get_offers_cache()
        if sale_offers:
            cache.cache_offers(
                address, area, "sale", sale_offers, cache_hours=LIVE_CACHE_HOURS, segment_key=segment_key
            )
        if rent_offers:
            cache.cache_offers(
                address, area, "rent", rent_offers, cache_hours=LIVE_CACHE_HOURS, segment_key=segment_key
            )

        return sale_offers[:max_offers], rent_offers[:max_offers]

    except CianAccessBlockedError:
        logger.error("❌ Live CIAN недоступен: маршрут заблокирован CIAN WAF/captcha")
        raise
    except Exception as e:
        logger.error(f"❌ Ошибка live-поиска CIAN: {e}", exc_info=True)
        # При ошибке — пробуем перезапустить Chrome для будущих запросов
        try:
            chrome.restart(reason=f"live search error: {e}")
        except Exception:
            pass
        return [], []


def _search_one_type(
    parser,
    driver,
    chrome,
    address: str,
    offer_type: str,
    district: str,
    city: str,
    street: str,
    area: float,
    synthetic_uuid: str,
    max_offers: int,
    segment_key: str,
    lot_coords: Optional[Tuple[float, float]] = None,
) -> List[Offer]:
    """Поиск офферов одного типа (sale/rent) со всех доступных страниц CIAN."""
    from bs4 import BeautifulSoup

    def _persist_progress(partial_offers: List[Offer]) -> None:
        for offer in partial_offers:
            offer.segment_key = segment_key
            offer.source = "live"
            offer.search_url = search_url
            offer.search_map_url = _build_search_map_url(search_url, lot_coords)
        if not LIVE_ONLY_MODE:
            _persist_partial_type_results(
                address=address,
                area=area,
                offer_type=offer_type,
                offers=partial_offers,
                segment_key=segment_key,
            )

    # ── Шаг 1: Загружаем первую страницу ──────────────────────────────
    search_url = parser.create_search_url(
        district, city, offer_type, area, street, page=1, segment_key=segment_key,
        lot_coords=lot_coords,
    )
    if not search_url:
        logger.warning(f"❌ Не удалось создать URL для {offer_type}")
        return []

    logger.info(f"🔍 Live CIAN URL ({offer_type}): {search_url}")

    search_page = parser.get_page(search_url)
    if not search_page:
        logger.warning(f"❌ Не удалось загрузить страницу {offer_type}")
        return []

    # Проверяем captcha используя надёжный метод парсера
    if parser.has_captcha(search_page):
        logger.warning(f"⚠️ Captcha/блокировка на {offer_type}. Перезапуск Chrome...")
        # A CIAN WAF/captcha response is tied to the current exit IP.  Rotate
        # the proxy when one is configured; a plain restart would retry the
        # same blocked route and waste the whole fallback budget.
        chrome.restart(reason=f"captcha on {offer_type}", ban_proxy=True)
        driver = chrome.get_driver()
        parser.driver = driver
        time.sleep(random.uniform(5, 10))
        search_page = parser.get_page(search_url)
        if not search_page:
            return []
        if parser.has_captcha(search_page):
            logger.error(f"❌ Captcha сохраняется после перезапуска Chrome для {offer_type}")
            return []

    # ── Шаг 2: Извлекаем ссылки с первой страницы ────────────────────
    search_soup = BeautifulSoup(search_page, "lxml")
    page1_urls = parser.extract_offer_links(search_soup)

    # ── Fallback: если 0 результатов, пробуем альтернативные стратегии ──
    effective_district = district  # Track which params are used for pagination
    effective_street = street
    effective_skip_area = False
    successful_fallback_name = ""
    if not page1_urls:
        logger.info(f"⚠️ 0 ссылок для {offer_type}, пробуем fallback стратегии...")
        fallback_deadline = time.monotonic() + LIVE_FALLBACK_BUDGET_SEC

        # Build a list of fallback strategies to try
        # Each: (name, district, city, street, skip_area_filter)
        fallback_strategies = []

        # Для sparse сегментов сразу ищем по городу — склады/производство редкие,
        # по одной улице часто 0 результатов.
        is_sparse = segment_key in SPARSE_SEGMENT_KEYS

        if is_sparse:
            # Strategy 0 (sparse): City-wide search — самый широкий, без улицы
            if district or street:
                fallback_strategies.append(("sparse_city_wide", "", city, "", False))
            # Strategy 1 (sparse): Street only — если по городу слишком много
            if street and district:
                fallback_strategies.append(("sparse_street_only", "", city, street, False))
        else:
            # Strategy 1: Search by street only (clear district)
            if street and district:
                fallback_strategies.append(("street_only", "", city, street, False))

            # Strategy 2: City-wide search (no district, no street)
            if district or street:
                fallback_strategies.append(("city_wide", "", city, "", False))

        # Strategy 3: Moscow oblast-wide search for MO cities
        if city and city.lower() in parser.mo_cities:
            fallback_strategies.append(("mo_region", "", "московская_область", "", False))

        # Strategy 4: City/region-wide without area constraints
        fallback_strategies.append(("no_area", "", city, "", True))
        if city and city.lower() in parser.mo_cities:
            fallback_strategies.append(("mo_region_no_area", "", "московская_область", "", True))

        for strategy_name, fb_district, fb_city, fb_street, skip_area in fallback_strategies:
            if time.monotonic() >= fallback_deadline:
                logger.warning(
                    "⏱️ Лимит fallback-поиска исчерпан для %s (%.0fs)",
                    offer_type,
                    LIVE_FALLBACK_BUDGET_SEC,
                )
                break
            fallback_url = parser.create_search_url(
                fb_district, fb_city, offer_type, area, fb_street,
                page=1, skip_area_filter=skip_area, segment_key=segment_key,
            )
            if not fallback_url or fallback_url == search_url:
                continue

            logger.info(f"🔄 Fallback '{strategy_name}' ({offer_type}): {fallback_url}")
            time.sleep(random.uniform(2, 5))

            fallback_page = parser.get_page(fallback_url)
            if not fallback_page:
                continue

            if parser.has_captcha(fallback_page):
                logger.warning(f"⚠️ Captcha на fallback '{strategy_name}'")
                continue

            search_soup = BeautifulSoup(fallback_page, "lxml")
            page1_urls = parser.extract_offer_links(search_soup)

            if page1_urls:
                logger.info(
                    f"✅ Fallback '{strategy_name}': найдено {len(page1_urls)} ссылок "
                    f"для {offer_type}!"
                )
                search_url = fallback_url
                effective_district = fb_district
                effective_street = fb_street
                effective_skip_area = skip_area
                successful_fallback_name = strategy_name
                break

            logger.info(f"ℹ️ Fallback '{strategy_name}': 0 ссылок для {offer_type}")

        # ── Cross-segment fallback ────────────────────────────────────────
        # Если по исходному сегменту ничего не найдено — пробуем смежные категории.
        if not page1_urls and segment_key in CROSS_SEGMENT_CHAIN:
            cross_segments = CROSS_SEGMENT_CHAIN[segment_key]
            logger.info(
                f"🔄 Cross-segment fallback для {offer_type}: "
                f"'{segment_key}' → {cross_segments}"
            )
            for cross_seg in cross_segments:
                if time.monotonic() >= fallback_deadline:
                    logger.warning(
                        "⏱️ Лимит cross-segment fallback исчерпан для %s",
                        offer_type,
                    )
                    break
                if cross_seg == segment_key:
                    continue
                cross_url = parser.create_search_url(
                    effective_district, city, offer_type, area, effective_street,
                    page=1, skip_area_filter=effective_skip_area, segment_key=cross_seg,
                )
                if not cross_url or cross_url == search_url:
                    continue
                logger.info(
                    f"🔄 Cross-segment '{cross_seg}' ({offer_type}): {cross_url}"
                )
                time.sleep(random.uniform(2, 5))
                cross_page = parser.get_page(cross_url)
                if not cross_page:
                    continue
                if parser.has_captcha(cross_page):
                    logger.warning(f"⚠️ Captcha на cross-segment '{cross_seg}'")
                    continue
                cross_soup = BeautifulSoup(cross_page, "lxml")
                page1_urls = parser.extract_offer_links(cross_soup)
                if page1_urls:
                    logger.info(
                        f"✅ Cross-segment '{cross_seg}': найдено {len(page1_urls)} ссылок "
                        f"для {offer_type}!"
                    )
                    search_url = cross_url
                    successful_fallback_name = f"cross_segment_{cross_seg}"
                    # Помечаем офферы что они из cross-segment
                    break
                logger.info(f"ℹ️ Cross-segment '{cross_seg}': 0 ссылок для {offer_type}")

    if not page1_urls:
        if "по вашему запросу ничего не найдено" in search_page.lower():
            logger.info(f"ℹ️ CIAN: ничего не найдено для {offer_type}")
        else:
            logger.warning(f"⚠️ Не найдены ссылки для {offer_type} (включая fallback)")
        return []

    all_offer_urls = list(page1_urls)
    logger.info(f"🔗 Страница 1: {len(page1_urls)} ссылок для {offer_type}")

    # ── Шаг 3: Определяем кол-во страниц и парсим остальные ──────────
    pagination_info = parser._extract_pagination_info(search_soup)
    total_pages = 1
    if pagination_info:
        total_pages = pagination_info.get('total_pages', 1)
        logger.info(f"📄 Пагинация: {total_pages} страниц для {offer_type}")

    if _should_skip_mo_fallback_pagination(
        segment_key=segment_key,
        fallback_name=successful_fallback_name or "",
        page1_count=len(page1_urls),
    ):
        logger.info(
            "📄 Skip pagination: fallback '%s' уже дал %s ссылок на первой странице "
            "(порог=%s)",
            successful_fallback_name,
            len(page1_urls),
            LIVE_PAGE1_LINKS_ENOUGH,
        )
        total_pages = 1

    max_pages = min(total_pages, LIVE_MAX_PAGES)

    if max_pages > 1:
        logger.info(f"📖 Загружаем страницы 2-{max_pages} для {offer_type}...")

        for page_num in range(2, max_pages + 1):
            # Проверяем лимит URL
            if len(all_offer_urls) >= max_offers:
                logger.info(f"📦 Достигнут лимит {max_offers} URL — прекращаем пагинацию")
                break

            page_url = parser.create_search_url(
                effective_district, city, offer_type, area, effective_street,
                page=page_num, skip_area_filter=effective_skip_area, segment_key=segment_key,
            )
            if not page_url:
                break

            # Пауза между страницами (как в old-project: 3-6 сек)
            time.sleep(random.uniform(3, 6))

            page_source = parser.get_page(page_url)
            if not page_source:
                logger.warning(f"⚠️ Не удалось загрузить страницу {page_num}")
                break

            if parser.has_captcha(page_source):
                logger.warning(f"⚠️ Captcha на странице {page_num}, прекращаем пагинацию")
                break

            page_soup = BeautifulSoup(page_source, "lxml")
            page_urls = parser.extract_offer_links(page_soup)

            if not page_urls:
                logger.info(f"📄 Страница {page_num}: 0 ссылок — конец пагинации")
                break

            all_offer_urls.extend(page_urls)
            logger.info(
                f"📄 Страница {page_num}: +{len(page_urls)} ссылок "
                f"(всего: {len(all_offer_urls)})"
            )
    else:
        logger.info(f"📄 Одна страница для {offer_type}")

    # Дедупликация URL
    seen = set()
    unique_urls = []
    for url in all_offer_urls:
        if url not in seen:
            seen.add(url)
            unique_urls.append(url)
    if len(unique_urls) < len(all_offer_urls):
        logger.info(f"🔄 Дедупликация: {len(all_offer_urls)} → {len(unique_urls)} уникальных URL")
    all_offer_urls = unique_urls

    # Ограничиваем по max_offers
    if len(all_offer_urls) > max_offers:
        logger.info(f"✂️ Обрезаем URLs: {len(all_offer_urls)} → {max_offers}")
        all_offer_urls = all_offer_urls[:max_offers]

    logger.info(
        f"🔗 Итого {len(all_offer_urls)} ссылок для парсинга ({offer_type}, "
        f"с {min(max_pages, total_pages)} страниц)"
    )

    # ── Шаг 4: Парсим офферы (tab-based или последовательно) ─────────
    TAB_THRESHOLD = 15
    offers: List[Offer] = []

    if len(all_offer_urls) > TAB_THRESHOLD:
        logger.info(
            f"🚀 Много ссылок ({len(all_offer_urls)} > {TAB_THRESHOLD}), "
            f"используем многовкладочную обработку для {offer_type}"
        )
        try:
            from parser.tab_based_parser import (
                ChromeResourcePressureError,
                get_tab_processor,
            )
            tab_processor = get_tab_processor(parser)
            tab_processor.driver = parser.driver
            tab_offers = tab_processor.process_offers_with_tabs(
                all_offer_urls, synthetic_uuid, offer_type, area, batch_size=4,
                progress_callback=_persist_progress,
            )
            if tab_offers:
                offers.extend(tab_offers)
                logger.info(
                    f"📦 Многовкладочно спарсено {len(tab_offers)}/{len(all_offer_urls)} "
                    f"офферов ({offer_type})"
                )
            else:
                logger.warning(
                    f"⚠️ Многовкладочная обработка не дала результатов для {offer_type}, "
                    f"fallback на последовательную"
                )
                offers = _parse_offers_sequential(
                    parser, all_offer_urls[:TAB_THRESHOLD], synthetic_uuid, offer_type, area,
                    progress_callback=_persist_progress,
                )
        except ChromeResourcePressureError:
            raise
        except Exception as e:
            logger.error(f"❌ Ошибка многовкладочной обработки {offer_type}: {e}")
            offers = _parse_offers_sequential(
                parser, all_offer_urls[:TAB_THRESHOLD], synthetic_uuid, offer_type, area,
                progress_callback=_persist_progress,
            )
    else:
        offers = _parse_offers_sequential(
            parser, all_offer_urls, synthetic_uuid, offer_type, area,
            progress_callback=_persist_progress,
        )

    for offer in offers:
        offer.segment_key = segment_key
        offer.source = "live"
        offer.search_url = search_url
        offer.search_map_url = _build_search_map_url(search_url, lot_coords)
        # Сохраняем имя успешной fallback-стратегии для трассировки
        if successful_fallback_name:
            offer.fallback_strategy = successful_fallback_name

    logger.info(f"📦 Итого спарсено {len(offers)}/{len(all_offer_urls)} офферов ({offer_type})")
    return offers


def _parse_offers_sequential(
    parser,
    offer_urls: List[str],
    synthetic_uuid: str,
    offer_type: str,
    area: float,
    progress_callback=None,
) -> List[Offer]:
    """Последовательный парсинг офферов по одному с паузами."""
    offers: List[Offer] = []
    for i, url in enumerate(offer_urls):
        try:
            offer = parser.parse_single_offer_with_driver(
                parser.driver, url, synthetic_uuid, offer_type, area
            )
            if offer:
                offers.append(offer)
                logger.info(
                    f"  ✅ [{i+1}/{len(offer_urls)}] {offer.address[:50]}... "
                    f"({offer.area}м², {offer.price:,.0f}₽)"
                )
                if progress_callback:
                    try:
                        progress_callback(list(offers))
                    except Exception as callback_error:
                        logger.warning("⚠️ Ошибка progress_callback в sequential parse: %s", callback_error)
            time.sleep(random.uniform(1.5, 4))
        except Exception as e:
            logger.warning(f"  ❌ [{i+1}/{len(offer_urls)}] Ошибка парсинга: {e}")
    return offers


def _compute_distances(
    offers: List[Offer],
    lot_coords: Tuple[float, float],
) -> None:
    """Вычислить расстояние от каждого оффера до адреса пользователя."""
    lot_lon, lot_lat = lot_coords
    geocoded = 0
    for offer in offers:
        if getattr(offer, "distance_to_lot", 0.0):
            offer.distance_is_known = True
            geocoded += 1
            continue
        # Если у оффера уже есть координаты (из map API) — считаем напрямую
        if getattr(offer, "lat", 0.0) and getattr(offer, "lon", 0.0):
            offer.distance_to_lot = _calculate_distance_km(
                lot_lon, lot_lat, offer.lon, offer.lat
            )
            offer.distance_is_known = True
            geocoded += 1
            continue
        offer_coords = _geocode_offer_address(offer.address)
        if offer_coords:
            offer.distance_to_lot = _calculate_distance_km(
                lot_lon, lot_lat, offer_coords[0], offer_coords[1]
            )
            offer.distance_is_known = True
            geocoded += 1
        else:
            # Не используем фиктивные 5км — это маскирует дальние офферы.
            offer.distance_to_lot = 0.0

    logger.info("📏 Live distance backfill: %s/%s", geocoded, len(offers))


_MAP_API_BLOCKED: Optional[float] = None  # timestamp когда последний раз видели капчу
_MAP_API_BLOCK_TTL = 600  # 10 минут — не пробуем снова


def _check_map_api_captcha(driver) -> bool:
    """
    Быстрая preflight-проверка: доступен ли CIAN map API или заблокирован капчей.
    Делает один лёгкий запрос (search-offers/meta) и смотрит ответ.
    Возвращает True если заблокирован (нужно пропустить map search).
    """
    global _MAP_API_BLOCKED

    # Если недавно видели блокировку — не проверяем снова
    if _MAP_API_BLOCKED and (time.time() - _MAP_API_BLOCKED) < _MAP_API_BLOCK_TTL:
        return True  # всё ещё заблокировано

    try:
        import urllib.request as _ur
        req = _ur.Request(
            "https://www.cian.ru/cian-api/mobile-site/v1/search-offers/meta/",
            headers={
                "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
                "Accept": "application/json",
                "Referer": "https://www.cian.ru/map/",
            }
        )
        with _ur.urlopen(req, timeout=5) as resp:
            body = resp.read(512).decode("utf-8", errors="replace")
            if "captcha" in body.lower() or "cian-captcha" in body.lower():
                logger.warning("🗺️ Map API заблокирован капчей (preflight)")
                _MAP_API_BLOCKED = time.time()
                return True
            logger.info("🗺️ Map API preflight OK")
            _MAP_API_BLOCKED = None
            return False
    except Exception as e:
        status = str(e)
        if "403" in status or "429" in status or "captcha" in status.lower():
            logger.warning("🗺️ Map API preflight заблокирован: %s", e)
            _MAP_API_BLOCKED = time.time()
            return True
        # Сетевая ошибка — не блокируем, пробуем через браузер
        logger.debug("🗺️ Map API preflight ошибка (не блокировка): %s", e)
        return False


def _search_via_map(
    driver,
    lot_coords: Tuple[float, float],
    offer_type: str,
    segment_key: str,
    area: float,
    radius_km: float = None,
    region_id: int = 1,
) -> List[Offer]:
    if radius_km is None:
        radius_km = float(CONFIG.get("area_search_radius", 5.0))
    """
    Дополнительный поиск через CIAN map API (XHR-перехват).

    lot_coords — (lon, lat) как везде в этом модуле.
    Возвращает [] при любой ошибке — вызывающий код использует cat.php как основу.
    """
    try:
        # Preflight: проверяем не заблокирован ли map API капчей
        if _check_map_api_captcha(driver):
            logger.info("🗺️ Map API пропускаем — заблокирован капчей (экономим ~10с)")
            return []

        from parser.cian_map_search import CianMapSearcher
        lot_lon, lot_lat = lot_coords
        searcher = CianMapSearcher(driver)
        return searcher.search_by_coords(
            lot_lat, lot_lon,
            deal_type=offer_type,
            segment_key=segment_key,
            area=area,
            radius_km=radius_km,
            region_id=region_id,
        )
    except Exception as exc:
        logger.warning("🗺️ Map search unavailable: %s", exc)
        return []


def _merge_list_and_map_offers(
    list_offers: List[Offer],
    map_offers: List[Offer],
) -> List[Offer]:
    """
    Объединяет офферы из cat.php (list) и map API.

    Приоритет map API: если один и тот же ID есть в обоих источниках,
    берём map-версию (у неё точные координаты). Map-only офферы добавляются
    в конец. Итог сортируется по distance_to_lot.
    """
    merged: Dict[str, Offer] = {}
    for offer in list_offers:
        merged[offer.id] = offer
    for offer in map_offers:
        merged[offer.id] = offer  # map API переопределяет list если тот же ID
    result = list(merged.values())
    result.sort(key=lambda o: o.distance_to_lot or 999.0)
    return result


def _read_cached_results(address: str, area: float, segment_key: str) -> Tuple[List[Offer], List[Offer]]:
    """Читает sale/rent из SQLite-кэша."""
    cache = _get_offers_cache()
    try:
        cached_sale = cache.get_cached_offers(address, area, "sale", segment_key=segment_key)
        cached_rent = cache.get_cached_offers(address, area, "rent", segment_key=segment_key)
        return cached_sale or [], cached_rent or []
    except Exception as e:
        logger.warning(f"⚠️ Ошибка чтения кэша: {e}")
        return [], []


async def _wait_for_cache_after_timeout(address: str, area: float, segment_key: str) -> Tuple[List[Offer], List[Offer]]:
    """
    После таймаута live-поиска пытается подобрать результат из кэша.
    Нужен для кейса, когда executor завершился немного позже таймаута.
    """
    if LIVE_TIMEOUT_CACHE_WAIT_SEC <= 0:
        return [], []

    deadline = time.monotonic() + LIVE_TIMEOUT_CACHE_WAIT_SEC
    poll_sec = max(0.5, LIVE_TIMEOUT_CACHE_POLL_SEC)

    while time.monotonic() < deadline:
        await asyncio.sleep(poll_sec)
        sale, rent = _read_cached_results(address, area, segment_key)
        if sale or rent:
            logger.info("💾 После таймаута найден кэш: %s sale, %s rent", len(sale), len(rent))
            return sale, rent

    return [], []


# ──────────────────────────────────────────────────────────────────────────────
#   Публичный async API
# ──────────────────────────────────────────────────────────────────────────────

async def search_analogs_live(
    address: str,
    area: float,
    district: str,
    city: str,
    segment_key: str = "office",
    lot_coords: Optional[Tuple[float, float]] = None,
    max_offers: int = LIVE_MAX_OFFERS,
    force_refresh: bool = False,
    offer_types: Tuple[str, ...] = ("sale", "rent"),
    search_mode: str = None,  # "both"|"list_only"|"map_only"|None → использует CIAN_SEARCH_MODE
) -> Tuple[List[Offer], List[Offer]]:
    """
    On-demand поиск аналогов через CIAN (async).

    1. Проверяет SQLite-кэш (OffersCache, TTL 24 часа)
    2. Если кэш пуст — запускает live-парсинг через ChromeSingleton
    3. Результаты сохраняются в SQLite + CSV
    """
    from parser.chrome_singleton import CianAccessBlockedError, ChromeStartupError

    if not is_live_search_enabled():
        logger.info("⏭️ Live-поиск отключён (live_analog_search: false)")
        return [], []

    requested_offer_types = tuple(
        offer_type for offer_type in offer_types
        if offer_type in {"sale", "rent"}
    ) or ("sale", "rent")

    # ── 1. Проверяем SQLite кэш ──────────────────────────────────────
    # Кэш читаем всегда (даже при LIVE_ONLY_MODE) — он нужен для recovery после таймаута.
    # LIVE_ONLY_MODE влияет только на то, куда сохранять (CSV vs SQLite) — управляется ниже.
    if not force_refresh:
        sale, rent = _read_cached_results(address, area, segment_key)
        if "sale" not in requested_offer_types:
            sale = []
        if "rent" not in requested_offer_types:
            rent = []
        if sale or rent:
            logger.info(
                f"💾 SQLite cache hit: {len(sale)} sale, {len(rent)} rent "
                f"(адрес='{address[:40]}...', сегмент='{segment_key}')"
            )
            return sale, rent
    else:
        logger.info("🧼 Пропускаем SQLite cache hit и форсируем live-refresh")

    # ── 2. Live поиск ─────────────────────────────────────────────────
    # Если передан явный search_mode — переопределяем глобальную константу для этого вызова
    effective_mode = search_mode or CIAN_SEARCH_MODE
    logger.info(f"🔴 Кэш пуст — запускаем live-поиск для '{address[:40]}...' (mode={effective_mode})")

    import functools
    loop = asyncio.get_event_loop()
    worker_future = loop.run_in_executor(
        _executor,
        functools.partial(
            _live_search_sync,
            address, area, district, city, segment_key, lot_coords, max_offers, offer_types,
            effective_mode,
        ),
    )
    try:
        sale_offers, rent_offers = await asyncio.wait_for(
            asyncio.shield(worker_future), timeout=LIVE_SEARCH_TIMEOUT
        )
    except asyncio.TimeoutError:
        logger.error(
            f"⏱️ Live-поиск таймаут {LIVE_SEARCH_TIMEOUT}с для '{district}', {city}, сегмент '{segment_key}'"
        )
        try:
            from parser.chrome_singleton import get_chrome

            chrome = get_chrome()
            chrome.abort_current(
                reason=f"live search timeout {address[:40]}",
                expected_generation=chrome.generation,
            )
            try:
                await asyncio.wait_for(
                    asyncio.shield(worker_future), timeout=LIVE_ABORT_GRACE_SEC
                )
            except Exception:  # noqa: BLE001
                pass
        except Exception as abort_error:  # noqa: BLE001
            logger.warning("Не удалось остановить timed-out live worker: %s", abort_error)
        # При таймауте всегда пробуем кэш — _persist_partial_type_results мог уже записать
        # частичные результаты даже при LIVE_ONLY_MODE.
        sale, rent = await _wait_for_cache_after_timeout(address, area, segment_key)
        if "sale" not in requested_offer_types:
            sale = []
        if "rent" not in requested_offer_types:
            rent = []
        if sale or rent:
            return sale, rent
        raise LiveSearchTimeoutError(
            f"Live CIAN search exceeded {LIVE_SEARCH_TIMEOUT}s and produced no cached result"
        )
    except CianAccessBlockedError:
        logger.error("❌ Live-поиск остановлен: CIAN заблокировал браузерный маршрут")
        raise
    except ChromeStartupError:
        logger.error("❌ Live-поиск остановлен: Chrome не удалось запустить")
        raise
    except Exception as e:
        logger.error(f"❌ Ошибка live-поиска: {e}", exc_info=True)
        return [], []

    # ── 3. Сохраняем в CSV (для Tier-1 совместимости) ─────────────────
    if not LIVE_ONLY_MODE:
        _append_offers_to_csv(sale_offers, _CSV_SALE)
        _append_offers_to_csv(rent_offers, _CSV_RENT)

    search_map_url = _build_search_map_url("", lot_coords)
    for offer in sale_offers:
        if not offer.search_map_url and lot_coords:
            offer.search_map_url = offer.search_url and _build_search_map_url(offer.search_url, lot_coords) or ""
    for offer in rent_offers:
        if not offer.search_map_url and lot_coords:
            offer.search_map_url = offer.search_url and _build_search_map_url(offer.search_url, lot_coords) or ""

    return sale_offers, rent_offers


def clear_live_cache():
    """Очищает expired записи из SQLite кэша."""
    try:
        cache = _get_offers_cache()
        cache.cleanup_expired()
        logger.info("🧹 Expired кэш очищен")
    except Exception as e:
        logger.warning(f"⚠️ Ошибка очистки кэша: {e}")
