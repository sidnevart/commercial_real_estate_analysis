"""
On-demand CIAN analog search.

Реализует механику старого проекта (district[0] / street[0] в URL CIAN)
в рамках новой on-demand архитектуры бота.

Двухуровневый поиск:
  Tier-1 (мгновенно): CSV-база (уже собранные аналоги)
  Tier-2 (15-120 сек): Live-парсинг CIAN через CianParserV2

Live-поиск доступен только когда feature-flag ``live_analog_search: true``
в config.yaml (по умолчанию false — не требует Selenium).
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
import math
import re
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeout
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from core.config import CONFIG
from core.models import Offer

logger = logging.getLogger(__name__)

# ─── Кэш результатов live-поиска (в памяти, на время работы бота) ──────────
# Ключ: (district_lower, city_lower, area_bucket)  — area_bucket = int(area/50)*50
_LIVE_CACHE: Dict[str, Tuple[List[Offer], List[Offer]]] = {}
_LIVE_CACHE_TTL = 3600  # 1 час
_LIVE_CACHE_TS: Dict[str, float] = {}

# Один executor для Selenium (CianParserV2 — синхронный)
_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="live_cian")

# Пути к CSV-кэшу
_CSV_SALE = Path(__file__).parent.parent / "cian_sale_all.csv"
_CSV_RENT = Path(__file__).parent.parent / "cian_rent_all.csv"

# Минимум аналогов из CSV, при котором live-поиск НЕ запускается
MIN_CSV_ANALOGS = CONFIG.get("live_search_min_csv_threshold", 3)

# Таймаут live-поиска (секунды)
LIVE_SEARCH_TIMEOUT = CONFIG.get("live_search_timeout_sec", 180)

# Максимум офферов за один live-поиск (на тип)
LIVE_MAX_OFFERS = CONFIG.get("live_search_max_offers", 10)


# ──────────────────────────────────────────────────────────────────────────────
#   Утилиты
# ──────────────────────────────────────────────────────────────────────────────

def is_live_search_enabled() -> bool:
    """Проверяет feature-flag live_analog_search."""
    return bool(CONFIG.get("live_analog_search", False))


def _area_bucket(area: float) -> int:
    """Округляем площадь до ближайших 50 м² для ключа кэша."""
    return max(50, (int(area) // 50) * 50)


def _cache_key(district: str, city: str, area: float) -> str:
    return f"{district.lower().strip()}|{city.lower().strip()}|{_area_bucket(area)}"


def _is_cache_valid(key: str) -> bool:
    ts = _LIVE_CACHE_TS.get(key, 0)
    return (time.time() - ts) < _LIVE_CACHE_TTL


def _calculate_distance_km(
    lon1: float, lat1: float,
    lon2: float, lat2: float,
) -> float:
    """Формула Vincenty (упрощённая через haversine для коротких расстояний)."""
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
    """Геокодирует адрес аналога через Yandex → OSM fallback."""
    try:
        from parser.main_v2 import yandex_geocode_address
        coords = yandex_geocode_address(address)
        if coords:
            return coords  # (lon, lat)
    except Exception:
        pass
    try:
        from geopy.geocoders import Nominatim
        geo = Nominatim(user_agent="cre_live_search/1.0", timeout=8)
        loc = geo.geocode(address, language="ru")
        if loc:
            return (loc.longitude, loc.latitude)
    except Exception:
        pass
    return None


# ──────────────────────────────────────────────────────────────────────────────
#   Сохранение в CSV (чтобы последующие запросы попали в Tier-1)
# ──────────────────────────────────────────────────────────────────────────────

_CSV_SALE_FIELDNAMES = [
    "№", "Адрес", "Район", "Площадь, м²", "Цена за м²",
    "Общая стоимость, ₽", "Расстояние, км", "Ссылка", "UUID лота", "ID объявления",
]


def _append_offers_to_csv(offers: List[Offer], csv_path: Path) -> None:
    """Добавляет новые аналоги в CSV, проверяя дубликаты по ID объявления."""
    if not offers:
        return
    try:
        # Читаем существующие ID
        existing_ids: set[str] = set()
        next_num = 1
        if csv_path.exists():
            with open(csv_path, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                rows = list(reader)
                next_num = len(rows) + 1
                for row in rows:
                    eid = row.get("ID объявления", "").strip()
                    if eid:
                        existing_ids.add(eid)

        new_rows = []
        for offer in offers:
            oid = str(offer.id).strip()
            if oid and oid in existing_ids:
                continue
            price_per_sqm = getattr(offer, "price_per_sqm", 0) or (
                offer.price / offer.area if offer.area > 0 else 0
            )
            distance = getattr(offer, "distance_to_lot", 0.0) or 0.0
            new_rows.append({
                "№": next_num,
                "Адрес": offer.address,
                "Район": getattr(offer, "district", ""),
                "Площадь, м²": f"{offer.area:,.1f} м²",
                "Цена за м²": f"{price_per_sqm:,.0f}₽",
                "Общая стоимость, ₽": f"{offer.price:,.0f}₽",
                "Расстояние, км": f"{distance:.1f} км",
                "Ссылка": offer.url or "",
                "UUID лота": getattr(offer, "lot_uuid", ""),
                "ID объявления": oid,
            })
            next_num += 1

        if new_rows:
            write_header = not csv_path.exists() or csv_path.stat().st_size == 0
            with open(csv_path, "a", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=_CSV_SALE_FIELDNAMES)
                if write_header:
                    writer.writeheader()
                writer.writerows(new_rows)
            logger.info(f"💾 Добавлено {len(new_rows)} аналогов в {csv_path.name}")
    except Exception as e:
        logger.warning(f"Не удалось сохранить аналоги в CSV: {e}")


# ──────────────────────────────────────────────────────────────────────────────
#   Синхронная часть (запускается в executor)
# ──────────────────────────────────────────────────────────────────────────────

def _live_search_sync(
    address: str,
    area: float,
    district: str,
    city: str,
    lot_coords: Optional[Tuple[float, float]],
    max_offers: int,
) -> Tuple[List[Offer], List[Offer]]:
    """
    Синхронная часть live-поиска. Запускается в ThreadPoolExecutor.

    Использует CianParserV2 ровно так же, как старый scheduler:
      - create_search_url() с district[0] или street[0]
      - parse_offers_from_address() → sale_offers, rent_offers
      - _add_geocoding_and_distance() для каждого аналога
    """
    from parser.cian_parser_v2 import CianParserV2

    # Synthetic UUID для live-поиска
    synthetic_uuid = f"live_{district.lower()}_{_area_bucket(area)}"

    parser = CianParserV2()
    try:
        logger.info(
            f"🔴 LIVE CIAN search: адрес='{address}', "
            f"район='{district}', город='{city}', площадь={area} м²"
        )

        # Сначала пробуем parse_offers_from_address — он извлечёт район/город из адреса
        # Если парсер не сможет извлечь район (короткий адрес), используем
        # район/город из геокодера напрямую через create_search_url.
        parser_district, parser_city = parser.extract_district_and_city(address)
        parser_street = parser.extract_street_name(address)

        # Если парсер не смог извлечь — подставляем из геокодера
        effective_district = parser_district or district.lower().strip()
        effective_city = parser_city or city.lower().strip() or "москва"
        effective_street = parser_street or ""

        logger.info(
            f"📍 Live search: район='{effective_district}', город='{effective_city}', "
            f"улица='{effective_street}' (parser: d='{parser_district}', c='{parser_city}')"
        )

        if effective_city == "москва" and not effective_district and not effective_street:
            logger.warning("⛔ Нет ни района, ни улицы для Москвы — live search невозможен")
            return [], []

        sale_offers: List[Offer] = []
        rent_offers: List[Offer] = []

        for offer_type in ['sale', 'rent']:
            search_url = parser.create_search_url(
                effective_district, effective_city, offer_type,
                area, effective_street, page=1
            )
            if not search_url:
                logger.warning(f"❌ Не удалось создать URL для {offer_type}")
                continue

            logger.info(f"🔍 Live CIAN URL ({offer_type}): {search_url}")
            search_page = parser.get_page(search_url)
            if not search_page:
                logger.warning(f"❌ Не удалось загрузить страницу {offer_type}")
                continue

            from bs4 import BeautifulSoup
            search_soup = BeautifulSoup(search_page, 'lxml')
            offer_urls = parser.extract_offer_links(search_soup)

            if not offer_urls:
                page_lower = search_page.lower()
                if "по вашему запросу ничего не найдено" in page_lower:
                    logger.info(f"ℹ️ Нет результатов для {offer_type}")
                else:
                    logger.warning(f"⚠️ Ссылки не найдены для {offer_type}")
                continue

            if len(offer_urls) > max_offers:
                offer_urls = offer_urls[:max_offers]

            from parser.threaded_parser import threaded_processor
            offers = threaded_processor.process_offers_batch(
                offer_urls, parser, synthetic_uuid, offer_type, area, batch_size=4
            )

            if offer_type == 'sale':
                sale_offers.extend(offers)
            else:
                rent_offers.extend(offers)

        # Вычисляем расстояние от адреса пользователя
        if lot_coords:
            lot_lon, lot_lat = lot_coords
            for offer in sale_offers + rent_offers:
                # Если парсер не посчитал расстояние — считаем сами
                if not getattr(offer, "distance_to_lot", 0.0):
                    offer_coords = _geocode_offer_address(offer.address)
                    if offer_coords:
                        offer.distance_to_lot = _calculate_distance_km(
                            lot_lon, lot_lat, offer_coords[0], offer_coords[1]
                        )
                    else:
                        offer.distance_to_lot = 5.0  # дефолт

        logger.info(
            f"✅ Live search завершён: "
            f"{len(sale_offers)} продажа, {len(rent_offers)} аренда"
        )
        return sale_offers[:max_offers], rent_offers[:max_offers]

    except Exception as e:
        logger.error(f"❌ Ошибка live-поиска CIAN: {e}", exc_info=True)
        return [], []
    finally:
        try:
            parser.close()
        except Exception:
            pass


# ──────────────────────────────────────────────────────────────────────────────
#   Публичный async API
# ──────────────────────────────────────────────────────────────────────────────

async def search_analogs_live(
    address: str,
    area: float,
    district: str,
    city: str,
    lot_coords: Optional[Tuple[float, float]] = None,
    max_offers: int = LIVE_MAX_OFFERS,
) -> Tuple[List[Offer], List[Offer]]:
    """
    On-demand поиск аналогов через CIAN (async, не блокирует event loop).

    Возвращает (sale_offers, rent_offers).

    Результаты кэшируются на 1 час по ключу (district, city, area_bucket)
    и сохраняются в CSV для последующего Tier-1 поиска.

    Требует feature-flag ``live_analog_search: true`` в config.yaml
    и установленного Chrome + ChromeDriver.
    """
    if not is_live_search_enabled():
        logger.info("⏭️ Live-поиск отключён (live_analog_search: false)")
        return [], []

    key = _cache_key(district, city, area)
    if key in _LIVE_CACHE and _is_cache_valid(key):
        sale, rent = _LIVE_CACHE[key]
        logger.info(f"💾 Live cache hit: {len(sale)} sale, {len(rent)} rent")
        return sale, rent

    loop = asyncio.get_event_loop()
    try:
        sale_offers, rent_offers = await asyncio.wait_for(
            loop.run_in_executor(
                _executor,
                _live_search_sync,
                address, area, district, city, lot_coords, max_offers,
            ),
            timeout=LIVE_SEARCH_TIMEOUT,
        )
    except asyncio.TimeoutError:
        logger.error(
            f"⏱️ Live-поиск превысил таймаут {LIVE_SEARCH_TIMEOUT}с "
            f"для '{district}', {city}"
        )
        return [], []
    except Exception as e:
        logger.error(f"❌ Ошибка live-поиска: {e}", exc_info=True)
        return [], []

    # Кэшируем
    _LIVE_CACHE[key] = (sale_offers, rent_offers)
    _LIVE_CACHE_TS[key] = time.time()

    # Сохраняем в CSV для Tier-1 поиска
    _append_offers_to_csv(sale_offers, _CSV_SALE)
    _append_offers_to_csv(rent_offers, _CSV_RENT)

    return sale_offers, rent_offers


def clear_live_cache():
    """Очищает кэш live-поиска (например, при обновлении данных)."""
    global _LIVE_CACHE, _LIVE_CACHE_TS
    _LIVE_CACHE.clear()
    _LIVE_CACHE_TS.clear()
    logger.info("🧹 Live-кэш очищен")
