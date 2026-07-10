"""
Сервис поиска аналогов недвижимости
"""
import asyncio
import json
import logging
import os
import re
from typing import List, Optional, Tuple
from core.models import Lot, Offer
from core.config import CONFIG
from datetime import datetime, timezone
from pathlib import Path

from parser.cian_street_registry import normalize_city_name

logger = logging.getLogger(__name__)

# Дефолтный радиус поиска из конфига
DEFAULT_RADIUS_KM = CONFIG.get('area_search_radius', 5.0)

# Максимум офферов для геокодирования (расчёт расстояния)
MAX_OFFERS_TO_GEOCODE = int(CONFIG.get("max_offers_to_geocode", 50))

# Если true — офферы без вычисленного расстояния отбрасываются при radius-filter.
RADIUS_DROP_UNKNOWN_DISTANCE = bool(CONFIG.get("radius_drop_unknown_distance", True))

# Если true — для МО после Tier-2 оставляем только офферы той же локальности.
STRICT_MO_LOCALITY_FILTER = bool(CONFIG.get("strict_mo_locality_filter", True))
ANALOG_SEARCH_LIVE_ONLY = bool(CONFIG.get("analog_search_live_only", True))
MO_SPARSE_RADIUS_FALLBACK_ENABLED = bool(
    CONFIG.get("mo_sparse_radius_fallback_enabled", True)
)
MO_SPARSE_RADIUS_FALLBACK_KM = float(
    CONFIG.get("mo_sparse_radius_fallback_km", 20.0)
)
MO_SPARSE_RADIUS_FALLBACK_LIMIT = int(
    CONFIG.get("mo_sparse_radius_fallback_limit", 3)
)

SIMILAR_OFFER_AREA_TOLERANCE = float(
    CONFIG.get("analog_dedupe_area_tolerance_m2", 1.0)
)
SIMILAR_OFFER_PRICE_TOLERANCE_RATIO = float(
    CONFIG.get("analog_dedupe_price_tolerance_ratio", 0.03)
)
MIN_VALID_RENT_PRICE_RUB = 1_000.0
MIN_VALID_RENT_PRICE_PER_SQM_MONTH = 50.0

# Локальный реестр проблемных кейсов для регрессионного прогона перед деплоем.
ANALOG_REGRESSION_REGISTRY_PATH = Path(
    CONFIG.get("analog_regression_registry_path", "data/analog_regressions.jsonl")
)

SUPPORTED_LIVE_SEGMENT_KEYS = {"office", "retail", "warehouse", "industrial", "building", "land"}
LEGACY_CSV_DEFAULT_SEGMENT_KEY = "office"
SPARSE_MO_SEGMENT_KEYS = {"retail", "warehouse", "industrial", "land"}
STRICT_MO_LOCALITY_SEGMENT_KEYS = {"office", "retail", "building", "land"}

# Cross-segment compatibility: при недостатке аналогов sparse-сегменты
# допускают смежные категории (склад ↔ производство ↔ здание).
CROSS_SEGMENT_COMPATIBILITY: dict[str, tuple[str, ...]] = {
    "warehouse": ("industrial", "building"),
    "industrial": ("warehouse", "building"),
    "building": ("warehouse", "industrial"),
    "retail": ("office",),
    "office": ("retail",),
}

# Плотно застроенные города МО рядом с Москвой: для них 20 км слишком широко.
MO_DENSE_CITIES = {
    "балашиха", "люберцы", "красногорск", "одинцово", "королёв", "королев",
    "мытищи", "химки", "подольск", "домодедово", "щёлково", "щелково",
    "реутов", "долгопрудный", "видное", "железнодорожный", "лыткарино",
    "котельники", "дзержинский", "лобня", "красково",
}
MO_DENSE_CITIES_RADIUS_KM = float(CONFIG.get("mo_dense_cities_radius_km", 5.0))


class AnalogSearchService:
    _LOCALITY_PREFIXES = (
        "городской округ ",
        "го ",
        "г о ",
        "г.о. ",
        "г. о. ",
        "муниципальный округ ",
        "город ",
        "г ",
        "г. ",
        "дер. ",
        "д. ",
        "д ",
        "поселок ",
        "посёлок ",
        "пос. ",
        "пос ",
        "пгт ",
        "рп ",
        "с. ",
        "с ",
        "деревня ",
        "село ",
        "рабочий поселок ",
        "рабочий посёлок ",
        "промышленная зона ",
        "промзона ",
        "индустриальный парк ",
        "логистический парк ",
    )

    _BROAD_REGION_NAMES = {
        "московская_область",
        "московская область",
        "москва",
    }
    _BAD_MOSCOW_DISTRICT_PREFIXES = (
        "историческая местность ",
        "жилой комплекс ",
        "жк ",
        "квартал ",
        "микрорайон ",
        "мкр ",
        "территория ",
        "тер. ",
    )

    @staticmethod
    def _looks_like_locality(value: str) -> bool:
        normalized = (value or "").strip().lower()
        extra_prefixes = (
            "микрорайон ",
            "мкр ",
            "мкр. ",
            "квартал ",
            "территория ",
            "тер. ",
        )
        return any(normalized.startswith(prefix) for prefix in (AnalogSearchService._LOCALITY_PREFIXES + extra_prefixes))

    @staticmethod
    def _is_bad_street_candidate(value: str, *, city: str = "", district: str = "") -> bool:
        normalized = (value or "").strip().lower()
        if not normalized:
            return True
        if AnalogSearchService._looks_like_locality(normalized):
            return True
        if city and normalized == city.strip().lower():
            return True
        if district and normalized == district.strip().lower():
            return True
        return False

    @staticmethod
    def _is_broad_region_name(value: str) -> bool:
        normalized = normalize_city_name(value or "").replace("ё", "е").strip()
        return normalized in AnalogSearchService._BROAD_REGION_NAMES

    @staticmethod
    def _is_bad_district_candidate(value: str, *, city: str = "") -> bool:
        normalized = (value or "").strip().lower().replace("ё", "е")
        if not normalized:
            return True
        if city and normalize_city_name(city).replace("ё", "е").strip() == "москва":
            return any(
                normalized.startswith(prefix)
                for prefix in AnalogSearchService._BAD_MOSCOW_DISTRICT_PREFIXES
            )
        return False

    @staticmethod
    def _sanitize_district_candidate(value: str, *, city: str = "") -> str:
        return "" if AnalogSearchService._is_bad_district_candidate(value, city=city) else (value or "").strip()

    @staticmethod
    def normalize_segment_key(value: str) -> str:
        value = (value or "").strip().lower()
        aliases = {
            "офис": "office",
            "office": "office",
            "стрит-ритейл": "retail",
            "ритейл": "retail",
            "retail": "retail",
            "торговля": "retail",
            "street retail": "retail",
            "осз": "building",
            "осз / здание": "building",
            "здание": "building",
            "building": "building",
            "склад": "warehouse",
            "warehouse": "warehouse",
            "производство": "industrial",
            "industrial": "industrial",
            "земля": "land",
            "land": "land",
            "другое": "other",
            "other": "other",
        }
        return aliases.get(value, value or LEGACY_CSV_DEFAULT_SEGMENT_KEY)

    @staticmethod
    def _offer_matches_segment(
        offer: Offer,
        segment_key: str,
        *,
        allow_cross_segment: bool = False,
    ) -> bool:
        offer_segment_key = AnalogSearchService.normalize_segment_key(
            getattr(offer, "segment_key", "") or ""
        )
        if not offer_segment_key:
            return segment_key == LEGACY_CSV_DEFAULT_SEGMENT_KEY
        if offer_segment_key == segment_key:
            return True
        if allow_cross_segment:
            compatible = CROSS_SEGMENT_COMPATIBILITY.get(segment_key, ())
            return offer_segment_key in compatible
        return False

    @staticmethod
    def _filter_by_segment(
        offers: List[Offer],
        *,
        segment_key: str,
        allow_cross_segment: bool = False,
    ) -> List[Offer]:
        normalized_segment_key = AnalogSearchService.normalize_segment_key(segment_key)
        filtered = [
            offer for offer in offers
            if AnalogSearchService._offer_matches_segment(
                offer, normalized_segment_key, allow_cross_segment=allow_cross_segment
            )
        ]
        dropped = len(offers) - len(filtered)
        if dropped:
            logger.info(
                "🏷️ Segment filter (%s%s): отброшено %s офферов другого сегмента",
                normalized_segment_key,
                "+cross" if allow_cross_segment else "",
                dropped,
            )
        return filtered

    @staticmethod
    def infer_segment_key_from_lot(lot: Lot) -> str:
        explicit_raw_segment = (getattr(lot, "segment_key", "") or "").strip()
        if explicit_raw_segment:
            return AnalogSearchService.normalize_segment_key(explicit_raw_segment)

        raw_parts = [
            getattr(lot, "property_category", "") or "",
            getattr(lot, "category", "") or "",
            getattr(lot, "name", "") or "",
        ]
        raw = " ".join(part for part in raw_parts if part).strip().lower().replace("ё", "е")
        if not raw:
            return "other"

        keyword_groups = [
            ("land", ("земел", "земля", "участок")),
            ("warehouse", ("склад", "storage")),
            ("industrial", ("производ", "цех", "industrial")),
            ("retail", ("торгов", "street retail", "ритейл", "магазин", "общепит", "кафе", "ресторан")),
            ("building", ("осз", "здание", "сооружен", "комплекс", "единый недвижимый комплекс")),
            ("office", ("офис", "office", "коворкинг", "coworking", "бизнес-центр")),
        ]
        for segment_key, keywords in keyword_groups:
            if any(keyword in raw for keyword in keywords):
                return segment_key

        return "other"

    @staticmethod
    def _record_regression_case(
        *,
        reason: str,
        address: str,
        radius_km: float,
        district: str = "",
        street: str = "",
        city: str = "",
        area: float = 0.0,
        sale_count: int = 0,
        rent_count: int = 0,
        extra: Optional[dict] = None,
    ) -> None:
        """Сохраняет проблемный кейс в JSONL для последующих regression smoke-тестов."""
        if not address.strip():
            return
        if os.getenv("PYTEST_CURRENT_TEST"):
            return
        try:
            ANALOG_REGRESSION_REGISTRY_PATH.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "captured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "source": "analog_search_runtime",
                "reason": reason,
                "address": address,
                "district": district,
                "street": street,
                "city": city,
                "area": area,
                "radius_km": radius_km,
                "sale_count": sale_count,
                "rent_count": rent_count,
            }
            if extra:
                payload["extra"] = extra

            with ANALOG_REGRESSION_REGISTRY_PATH.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(payload, ensure_ascii=False) + "\n")
        except Exception as e:
            logger.warning("Не удалось сохранить regression case для '%s': %s", address, e)

    @staticmethod
    def _normalize_locality(value: str) -> str:
        value = normalize_city_name(value or "").replace("ё", "е").strip()
        for prefix in AnalogSearchService._LOCALITY_PREFIXES:
            if value.startswith(prefix):
                value = value[len(prefix):].strip()
        value = re.sub(r"\s+", " ", value).strip(" ,.")
        return value

    @staticmethod
    def _address_matches_target_locality(address: str, target_city: str) -> bool:
        target_city_norm = AnalogSearchService._normalize_locality(target_city)
        if not target_city_norm:
            return True

        address_norm = (address or "").lower().replace("ё", "е")
        address_norm = re.sub(r"[^\w\s,.-]", " ", address_norm)
        address_norm = re.sub(r"\s+", " ", address_norm).strip()
        if not address_norm:
            return False

        chunks = [chunk.strip() for chunk in address_norm.split(",") if chunk.strip()]
        # CIAN обычно держит регион/город/локальность в начале адреса; не смотрим хвост
        # со street/building, чтобы не ловить ложные совпадения по названиям улиц/ЖК.
        for chunk in chunks[:4]:
            chunk_norm = AnalogSearchService._normalize_locality(chunk)
            if not chunk_norm:
                continue
            if chunk_norm == target_city_norm:
                return True
            if target_city_norm in chunk_norm.split():
                return True
            if re.search(rf"(^|[\s-]){re.escape(target_city_norm)}($|[\s-])", chunk_norm):
                return True

        if re.search(rf"(^|[\s,.-]){re.escape(target_city_norm)}($|[\s,.-])", address_norm):
            return True

        return False

    @staticmethod
    def _should_apply_strict_mo_locality(city: str, segment_key: str) -> bool:
        city_norm = AnalogSearchService._normalize_locality(city)
        if not STRICT_MO_LOCALITY_FILTER:
            return False
        if not city_norm:
            return False
        if city_norm in {"москва", "московская область", "московская_область"}:
            return False
        if AnalogSearchService.normalize_segment_key(segment_key) not in STRICT_MO_LOCALITY_SEGMENT_KEYS:
            return False
        return True

    @staticmethod
    def _filter_by_locality(
        offers: List[Offer],
        *,
        city: str,
        segment_key: str = LEGACY_CSV_DEFAULT_SEGMENT_KEY,
    ) -> List[Offer]:
        """Для МО оставляет только офферы из той же локальности/муниципалитета."""
        if not AnalogSearchService._should_apply_strict_mo_locality(city, segment_key):
            return offers

        target_city = AnalogSearchService._normalize_locality(city)
        filtered: List[Offer] = []
        dropped = 0

        for offer in offers:
            if AnalogSearchService._address_matches_target_locality(
                getattr(offer, "address", ""),
                target_city,
            ):
                filtered.append(offer)
            else:
                dropped += 1

        if dropped:
            logger.info(
                "📍 Locality filter (%s): отброшено %s офферов вне целевой локальности",
                target_city,
                dropped,
            )

        return filtered

    @staticmethod
    def _normalize_offer_pricing(offer: Offer) -> Offer:
        offer_type = str(getattr(offer, "type", "") or "").strip().lower()
        area = float(getattr(offer, "area", 0.0) or 0.0)
        price = float(getattr(offer, "price", 0.0) or 0.0)
        price_per_sqm = float(getattr(offer, "price_per_sqm", 0.0) or 0.0)

        if offer_type != "rent" or area <= 0:
            return offer

        if price >= MIN_VALID_RENT_PRICE_RUB:
            offer.price_per_sqm = price / area
            return offer

        if price_per_sqm >= MIN_VALID_RENT_PRICE_PER_SQM_MONTH:
            monthly_price_per_sqm = (
                price_per_sqm / 12.0 if price_per_sqm > 15_000 else price_per_sqm
            )
            offer.price_per_sqm = monthly_price_per_sqm
            offer.price = monthly_price_per_sqm * area

        return offer

    @staticmethod
    def _is_offer_valid(offer: Offer) -> bool:
        offer_type = str(getattr(offer, "type", "") or "").strip().lower()
        area = float(getattr(offer, "area", 0.0) or 0.0)
        price = float(getattr(offer, "price", 0.0) or 0.0)
        price_per_sqm = float(getattr(offer, "price_per_sqm", 0.0) or 0.0)

        if area <= 0:
            return False

        if offer_type == "rent":
            if price <= 0 and price_per_sqm > 0:
                price = price_per_sqm * area
            if price_per_sqm <= 0 and price > 0:
                price_per_sqm = price / area
            return (
                price >= MIN_VALID_RENT_PRICE_RUB
                and price_per_sqm >= MIN_VALID_RENT_PRICE_PER_SQM_MONTH
            )

        return price > 0

    @staticmethod
    def _count_valid_offers(offers: List[Offer], *, offer_type: str) -> int:
        normalized = [
            AnalogSearchService._normalize_offer_pricing(offer)
            for offer in offers
            if str(getattr(offer, "type", "") or "").strip().lower() == offer_type
        ]
        return sum(1 for offer in normalized if AnalogSearchService._is_offer_valid(offer))

    @staticmethod
    def _is_offer_area_relevant(offer: Offer, *, target_area: float) -> bool:
        if not target_area or target_area <= 0:
            return True

        offer_area = float(getattr(offer, "area", 0.0) or 0.0)
        if offer_area <= 0:
            return False

        min_ratio = float(CONFIG.get("analogs_area_min_ratio", 0.5))
        max_ratio = float(CONFIG.get("analogs_area_max_ratio", 1.5))
        min_area = target_area * min_ratio
        max_area = target_area * max_ratio
        return min_area <= offer_area <= max_area

    @staticmethod
    def _count_relevant_offers(
        offers: List[Offer],
        *,
        offer_type: str,
        target_area: float,
    ) -> int:
        normalized = [
            AnalogSearchService._normalize_offer_pricing(offer)
            for offer in offers
            if str(getattr(offer, "type", "") or "").strip().lower() == offer_type
        ]
        return sum(
            1
            for offer in normalized
            if (
                AnalogSearchService._is_offer_valid(offer)
                and AnalogSearchService._is_offer_area_relevant(offer, target_area=target_area)
            )
        )

    @staticmethod
    def _count_offers_by_type(offers: List[Offer], *, offer_type: str) -> int:
        normalized_offer_type = str(offer_type or "").strip().lower()
        return sum(
            1
            for offer in offers
            if str(getattr(offer, "type", "") or "").strip().lower() == normalized_offer_type
        )

    @staticmethod
    def _filter_invalid_offers(offers: List[Offer]) -> List[Offer]:
        filtered: List[Offer] = []
        dropped = 0
        for offer in offers:
            normalized = AnalogSearchService._normalize_offer_pricing(offer)
            if AnalogSearchService._is_offer_valid(normalized):
                filtered.append(normalized)
            else:
                dropped += 1

        if dropped:
            logger.info("🧹 Pricing filter: отброшено %s офферов с невалидной ценой", dropped)

        return filtered

    @staticmethod
    def _filter_by_area(
        offers: List[Offer],
        *,
        target_area: float,
    ) -> List[Offer]:
        """
        Финальный фильтр по площади для всей выдачи аналогов.

        1. Предпочитаем строгий диапазон `min_ratio..max_ratio`.
        2. Если строгий диапазон пуст, берём несколько ближайших по площади
           из `hard_max_ratio` коридора, чтобы не схлопывать выдачу в 0.
        """
        if not offers or not target_area or target_area <= 0:
            return offers

        min_ratio = float(CONFIG.get("analogs_area_min_ratio", 0.5))
        max_ratio = float(CONFIG.get("analogs_area_max_ratio", 1.5))
        hard_max_ratio = float(CONFIG.get("analogs_area_hard_max_ratio", 2.0))
        fallback_limit = int(CONFIG.get("analogs_area_fallback_limit", 3))

        min_area = target_area * min_ratio
        max_area = target_area * max_ratio
        strict = [
            offer for offer in offers
            # area=0 → площадь неизвестна (map_api кластер) — не фильтруем, оставляем
            if not getattr(offer, "area", 0.0) or min_area <= offer.area <= max_area
        ]
        dropped_strict = len(offers) - len(strict)

        if strict:
            if dropped_strict > 0:
                logger.info(
                    "📐 Area filter: отброшено %s офферов вне строгого диапазона %.1f..%.1f м²",
                    dropped_strict,
                    min_area,
                    max_area,
                )
            return strict

        hard_min_area = target_area / hard_max_ratio if hard_max_ratio > 0 else 0.0
        hard_max_area = target_area * hard_max_ratio
        fallback = [
            offer for offer in offers
            if getattr(offer, "area", 0.0) and hard_min_area <= offer.area <= hard_max_area
        ]

        if not fallback:
            logger.info(
                "📐 Area filter: все офферы вне даже жёсткого диапазона %.1f..%.1f м²",
                hard_min_area,
                hard_max_area,
            )
            return []

        fallback.sort(key=lambda offer: abs(offer.area - target_area))
        limited = fallback[:fallback_limit]
        logger.info(
            "📐 Area filter: строгий диапазон пуст, оставляем %s ближайших по площади "
            "в жёстком диапазоне %.1f..%.1f м²",
            len(limited),
            hard_min_area,
            hard_max_area,
        )
        return limited

    @staticmethod
    def _resolve_search_location(
        address: str,
        *,
        district: str,
        street: str,
        city: str,
    ) -> tuple[str, str, str]:
        effective_district = (district or "").strip()
        effective_street = (street or "").strip()
        effective_city = (city or "").strip()
        address_text = (address or "").strip()
        effective_district = AnalogSearchService._sanitize_district_candidate(
            effective_district,
            city=effective_city,
        )

        if (
            effective_district
            and effective_street
            and effective_city
            and not AnalogSearchService._looks_like_locality(effective_city)
            and not AnalogSearchService._looks_like_locality(effective_district)
            and not AnalogSearchService._is_broad_region_name(effective_city)
            and not AnalogSearchService._is_bad_street_candidate(
                effective_street,
                city=effective_city,
                district=effective_district,
            )
        ):
            return effective_district, effective_street, effective_city

        if not address_text or (
            "," not in address_text and not re.search(r"[а-яё]", address_text.lower())
        ):
            return effective_district, effective_street, effective_city

        try:
            from parser.google_sheets import _extract_street_from_address

            if not effective_street:
                effective_street = (_extract_street_from_address(address_text) or "").strip()
        except Exception:
            pass

        try:
            from parser.cian_parser_v2 import CianParserV2

            parser = CianParserV2(skip_driver_init=True)
            parsed_district, parsed_city = parser.extract_district_and_city(address_text)
            parsed_street = parser.extract_street_name(address_text) or ""
            parsed_city = (parsed_city or "").strip()
            parsed_district = AnalogSearchService._sanitize_district_candidate(
                parsed_district,
                city=parsed_city or effective_city,
            )

            if (
                not effective_district
                or (
                    AnalogSearchService._looks_like_locality(effective_district)
                    and parsed_district
                    and parsed_district.strip().lower() != effective_district.strip().lower()
                )
            ):
                effective_district = (parsed_district or "").strip()
            if (
                not effective_city
                or AnalogSearchService._looks_like_locality(effective_city)
                or AnalogSearchService._is_broad_region_name(effective_city)
            ):
                effective_city = (parsed_city or "").strip()
            if AnalogSearchService._is_bad_street_candidate(
                effective_street,
                city=effective_city,
                district=effective_district,
            ):
                candidate_street = parsed_street.strip()
                effective_street = (
                    ""
                    if AnalogSearchService._is_bad_street_candidate(
                        candidate_street,
                        city=effective_city,
                        district=effective_district,
                    )
                    else candidate_street
                )
        except Exception as e:
            logger.debug("Не удалось авто-извлечь district/city/street из адреса '%s': %s", address, e)

        effective_district = AnalogSearchService._sanitize_district_candidate(
            effective_district,
            city=effective_city,
        )
        return effective_district, effective_street, effective_city

    @staticmethod
    async def find_analogs_for_address(
        address: str,
        radius_km: float = None,
        district: str = "",
        street: str = "",
        city: str = "",
        segment_key: str = LEGACY_CSV_DEFAULT_SEGMENT_KEY,
        area: float = 0.0,
        lot_coords=None,
        required_offer_types: Tuple[str, ...] = ("sale", "rent"),
        search_trace=None,  # Optional[SearchTrace] — для трассировки поиска
        search_mode: str = None,  # "both"|"list_only"|"map_only"|None (использует CIAN_SEARCH_MODE)
    ) -> List[Offer]:
        """
        Двухуровневый поиск аналогов.

        Tier-1 (мгновенно): CSV-база с фильтрацией по району/улице.
        Tier-2 (15-120 сек): Live-парсинг CIAN — запускается только при
          ``live_analog_search: true`` в config.yaml и когда Tier-1 вернул
          меньше MIN_CSV_ANALOGS аналогов на тип.

        После получения офферов — вычисляет расстояние от lot_coords
        до каждого оффера через haversine (геокодируя адрес оффера).

        Args:
            address:    Адрес для поиска (оригинальный, не нормализованный)
            radius_km:  Радиус поиска в км
            district:   Район из геокодера (аналог district[0] в CIAN URL)
            street:     Улица (аналог street[0] в CIAN URL)
            city:       Город из геокодера (москва, балашиха и т.д.)
            segment_key: Ключ сегмента (office/retail/building/...)
            area:       Площадь в м² (нужна для live-поиска и Tier-2 кэша)
            lot_coords: (lon, lat) для расчёта расстояния
        """
        from parser.live_analog_search import (
            LiveSearchTimeoutError,
            search_analogs_live,
            is_live_search_enabled,
        )
        # Минимум аналогов из CSV, при котором live-поиск НЕ запускается
        MIN_CSV_ANALOGS = CONFIG.get("live_search_min_csv_threshold", 3)
        normalized_segment_key = AnalogSearchService.normalize_segment_key(segment_key)
        requested_offer_types = tuple(
            offer_type for offer_type in required_offer_types
            if offer_type in {"sale", "rent"}
        ) or ("sale", "rent")

        effective_radius = radius_km if radius_km is not None else DEFAULT_RADIUS_KM
        effective_district, effective_street, effective_city = (
            AnalogSearchService._resolve_search_location(
                address,
                district=district,
                street=street,
                city=city,
            )
        )
        logger.info(
            f"🔍 find_analogs: address='{address[:50]}', district='{effective_district}', "
            f"city='{effective_city}', street='{effective_street}', segment='{normalized_segment_key}', radius={effective_radius}"
        )

        # Событие геокода в трассе + режим поиска
        if search_trace is not None:
            _geocode_detail = (
                f"{effective_city}, {effective_district}" if effective_district
                else effective_city or address[:40]
            )
            search_trace.add("geocode", "📍", "Геокод", detail=_geocode_detail)
            # Сохраняем режим поиска — отображается в заголовке спойлера
            if search_mode:
                search_trace.search_mode = search_mode

        try:
            from parser.chrome_singleton import (
                ChromeStartupError,
                CianAccessBlockedError,
            )
            from parser.google_sheets import (
                find_analogs_by_address_in_sheets,
                find_historical_analogs_by_address,
                reset_geocode_counter,
            )
            reset_geocode_counter()

            live_failure: Optional[Exception] = None

            async def _search_live_or_classify(**kwargs):
                nonlocal live_failure
                if live_failure is not None:
                    return [], []
                try:
                    return await search_analogs_live(**kwargs)
                except (
                    CianAccessBlockedError,
                    ChromeStartupError,
                    LiveSearchTimeoutError,
                ) as exc:
                    live_failure = exc
                    if isinstance(exc, LiveSearchTimeoutError):
                        failure_detail = "live_timeout"
                    elif isinstance(exc, ChromeStartupError):
                        failure_detail = "chrome_startup"
                    else:
                        failure_detail = "cian_access_blocked"
                    logger.warning(
                        "Live CIAN failed (%s); preparing historical fallback",
                        failure_detail,
                    )
                    if search_trace is not None:
                        search_trace.add(
                            "live_failure",
                            "⚠️",
                            "Live CIAN недоступен",
                            detail=failure_detail,
                        )
                    return [], []

            # ── Tier-1: CSV ───────────────────────────────────────────────────
            if ANALOG_SEARCH_LIVE_ONLY:
                logger.info("🟢 analog_search_live_only=true: Tier-1 CSV пропущен")
                csv_analogs = []
            else:
                csv_analogs = find_analogs_by_address_in_sheets(
                    address, effective_radius,
                    district=effective_district, street=effective_street,
                    city=effective_city,
                    segment_key=normalized_segment_key,
                )
                csv_analogs = AnalogSearchService._filter_by_segment(
                    csv_analogs,
                    segment_key=normalized_segment_key,
                )

            sale_csv = [a for a in csv_analogs if getattr(a, "type", "") == "sale"]
            rent_csv = [a for a in csv_analogs if getattr(a, "type", "") == "rent"]
            sale_csv = [
                AnalogSearchService._normalize_offer_pricing(offer)
                for offer in sale_csv
            ]
            rent_csv = [
                AnalogSearchService._normalize_offer_pricing(offer)
                for offer in rent_csv
            ]

            logger.info(
                f"📊 Tier-1 CSV: {len(sale_csv)} sale, {len(rent_csv)} rent"
            )
            if search_trace is not None:
                _tier1_total = len(sale_csv) + len(rent_csv)
                if ANALOG_SEARCH_LIVE_ONLY:
                    search_trace.add("tier1", "⏭️", "Tier-1 CSV пропущен (live_only)", count_out=0)
                else:
                    search_trace.add("tier1", "📂", "Tier-1 CSV", count_out=_tier1_total)

            # ── Tier-2: Live CIAN (если включён и CSV пустой/мало данных) ────
            live_enabled = is_live_search_enabled() and address.strip()
            tier2_attempted = False

            if live_enabled:
                if ANALOG_SEARCH_LIVE_ONLY:
                    valid_sale_count = 0
                    valid_rent_count = 0
                    need_sale = "sale" in requested_offer_types
                    need_rent = "rent" in requested_offer_types
                else:
                    valid_sale_count = AnalogSearchService._count_relevant_offers(
                        sale_csv,
                        offer_type="sale",
                        target_area=area,
                    )
                    valid_rent_count = AnalogSearchService._count_relevant_offers(
                        rent_csv,
                        offer_type="rent",
                        target_area=area,
                    )
                    need_sale = "sale" in requested_offer_types and valid_sale_count < MIN_CSV_ANALOGS
                    need_rent = "rent" in requested_offer_types and valid_rent_count < MIN_CSV_ANALOGS

                if need_sale or need_rent:
                    if normalized_segment_key not in SUPPORTED_LIVE_SEGMENT_KEYS:
                        logger.warning(
                            "⏭️ Tier-2 Live CIAN отключён для сегмента '%s': "
                            "segment-specific query spec ещё не настроен",
                            normalized_segment_key,
                        )
                    else:
                        tier2_attempted = True
                        logger.info(
                            f"🔴 Tier-2 Live CIAN: недостаточно данных в CSV "
                            f"(sale={valid_sale_count}, rent={valid_rent_count}, "
                            f"min={MIN_CSV_ANALOGS}), запускаем live-поиск"
                        )
                        live_sale, live_rent = await _search_live_or_classify(
                            address=address,
                            area=area,
                            district=effective_district,
                            city=effective_city,
                            segment_key=normalized_segment_key,
                            lot_coords=lot_coords,
                            offer_types=requested_offer_types,
                            search_mode=search_mode,
                        )
                        sale_csv = AnalogSearchService._merge_offers(sale_csv, live_sale)
                        rent_csv = AnalogSearchService._merge_offers(rent_csv, live_rent)

                        refreshed_sale_count = AnalogSearchService._count_relevant_offers(
                            sale_csv,
                            offer_type="sale",
                            target_area=area,
                        )
                        refreshed_rent_count = AnalogSearchService._count_relevant_offers(
                            rent_csv,
                            offer_type="rent",
                            target_area=area,
                        )

                        sparse_mo_partial_ok = (
                            AnalogSearchService._should_use_sparse_mo_radius_fallback(
                                effective_city,
                                normalized_segment_key,
                            )
                            and (
                                (
                                    not need_sale
                                    or valid_sale_count > 0
                                    or refreshed_sale_count > 0
                                )
                                and (
                                    not need_rent
                                    or valid_rent_count > 0
                                    or refreshed_rent_count > 0
                                )
                            )
                        )

                        if live_failure is None and (
                            (need_sale and refreshed_sale_count < MIN_CSV_ANALOGS)
                            or (need_rent and refreshed_rent_count < MIN_CSV_ANALOGS)
                        ):
                            if sparse_mo_partial_ok:
                                logger.info(
                                    "⏭️ Пропускаем повторный live force-refresh: "
                                    "sparse МО сегмент '%s' уже дал частичный результат "
                                    "(sale=%s, rent=%s)",
                                    normalized_segment_key,
                                    refreshed_sale_count,
                                    refreshed_rent_count,
                                )
                            else:
                                logger.info(
                                    "🧼 Live cache недостаточен после валидации "
                                    "(sale=%s, rent=%s). Принудительно обновляем live-данные",
                                    refreshed_sale_count,
                                    refreshed_rent_count,
                                )
                                fresh_sale, fresh_rent = await _search_live_or_classify(
                                    address=address,
                                    area=area,
                                    district=effective_district,
                                    city=effective_city,
                                    segment_key=normalized_segment_key,
                                    lot_coords=lot_coords,
                                    force_refresh=True,
                                    offer_types=requested_offer_types,
                                    search_mode=search_mode,
                                )
                                sale_csv = AnalogSearchService._merge_offers(sale_csv, fresh_sale)
                                rent_csv = AnalogSearchService._merge_offers(rent_csv, fresh_rent)

                        logger.info(
                            f"📊 После Tier-2: {len(sale_csv)} sale, {len(rent_csv)} rent"
                        )
                        if search_trace is not None:
                            _t2_total = len(sale_csv) + len(rent_csv)
                            search_trace.add("tier2", "🔄", "Tier-2 Live CIAN", count_out=_t2_total)

            async def _finalize_analogs(*, record_failures: bool) -> List[Offer]:
                sale_part = sale_csv if "sale" in requested_offer_types else []
                rent_part = rent_csv if "rent" in requested_offer_types else []
                all_analogs = sale_part + rent_part

                if not all_analogs:
                    return []

                _raw_count = len(all_analogs)
                all_analogs = AnalogSearchService._deduplicate_offers(all_analogs)
                _after_dedup = len(all_analogs)
                if search_trace is not None and _raw_count > 0:
                    search_trace.add("dedup", "📊", "Воронка: сырых → дедуп",
                                     count_in=_raw_count, count_out=_after_dedup)

                all_analogs = AnalogSearchService._filter_invalid_offers(all_analogs)
                before_locality_count = len(all_analogs)
                all_analogs = AnalogSearchService._filter_by_locality(
                    all_analogs,
                    city=city,
                    segment_key=normalized_segment_key,
                )
                if search_trace is not None:
                    search_trace.add("locality", "📍", "Фильтр района",
                                     count_in=before_locality_count, count_out=len(all_analogs))
                if record_failures and before_locality_count > 0 and not all_analogs:
                    AnalogSearchService._record_regression_case(
                        reason="locality_filter_removed_all",
                        address=address,
                        radius_km=effective_radius,
                        district=effective_district,
                        street=effective_street,
                        city=effective_city,
                        area=area,
                        sale_count=len(sale_csv),
                        rent_count=len(rent_csv),
                        extra={"before_locality_count": before_locality_count},
                    )

                before_area_count = len(all_analogs)
                all_analogs = AnalogSearchService._filter_by_area(
                    all_analogs,
                    target_area=area,
                )
                if search_trace is not None:
                    search_trace.add("area", "📐", "Фильтр площади",
                                     count_in=before_area_count, count_out=len(all_analogs))
                if record_failures and before_area_count > 0 and not all_analogs:
                    AnalogSearchService._record_regression_case(
                        reason="area_filter_removed_all",
                        address=address,
                        radius_km=effective_radius,
                        district=effective_district,
                        street=effective_street,
                        city=effective_city,
                        area=area,
                        sale_count=len(sale_csv),
                        rent_count=len(rent_csv),
                        extra={"before_area_count": before_area_count},
                    )

                before_radius_count = len(all_analogs)
                if lot_coords:
                    all_analogs = await AnalogSearchService._compute_distances(
                        all_analogs, lot_coords
                    )
                    radius_candidates = list(all_analogs)
                    all_analogs = AnalogSearchService._filter_by_radius(
                        all_analogs, effective_radius
                    )
                    if search_trace is not None:
                        search_trace.add("radius", "📏", f"Радиус {effective_radius}км",
                                         count_in=before_radius_count, count_out=len(all_analogs))
                    if before_radius_count > 0 and len(all_analogs) < MIN_CSV_ANALOGS:
                        recovered_sparse = AnalogSearchService._recover_sparse_mo_radius_candidates(
                            radius_candidates,
                            current_offers=all_analogs,
                            city=effective_city,
                            segment_key=normalized_segment_key,
                            radius_km=effective_radius,
                            target_area=area,
                            min_count=MIN_CSV_ANALOGS,
                        )
                        if recovered_sparse:
                            all_analogs = recovered_sparse

                    if record_failures and before_radius_count > 0 and not all_analogs:
                        AnalogSearchService._record_regression_case(
                            reason="radius_filter_removed_all",
                            address=address,
                            radius_km=effective_radius,
                            district=effective_district,
                            street=effective_street,
                            city=effective_city,
                            area=area,
                            sale_count=len(sale_csv),
                            rent_count=len(rent_csv),
                            extra={"before_radius_count": before_radius_count},
                        )

                sorted_analogs = AnalogSearchService._sort_offers_by_relevance(all_analogs)
                final_analogs = await AnalogSearchService._filter_unpublished_final_offers(
                    sorted_analogs
                )
                if search_trace is not None:
                    search_trace.add(
                        "final_validation",
                        "🔗",
                        "Проверка активности объявлений",
                        count_in=len(sorted_analogs),
                        count_out=len(final_analogs),
                    )
                if record_failures and sorted_analogs and not final_analogs:
                    AnalogSearchService._record_regression_case(
                        reason="final_unpublished_filter_removed_all",
                        address=address,
                        radius_km=effective_radius,
                        district=effective_district,
                        street=effective_street,
                        city=effective_city,
                        area=area,
                        sale_count=len(sale_csv),
                        rent_count=len(rent_csv),
                        extra={"validated_candidates": len(sorted_analogs)},
                    )
                return final_analogs

            final_analogs = await _finalize_analogs(record_failures=False)

            if (
                live_enabled
                and (ANALOG_SEARCH_LIVE_ONLY or not tier2_attempted)
                and normalized_segment_key in SUPPORTED_LIVE_SEGMENT_KEYS
            ):
                final_sale_count = AnalogSearchService._count_offers_by_type(final_analogs, offer_type="sale")
                final_rent_count = AnalogSearchService._count_offers_by_type(final_analogs, offer_type="rent")
                need_postfilter_sale = "sale" in requested_offer_types and final_sale_count < MIN_CSV_ANALOGS
                need_postfilter_rent = "rent" in requested_offer_types and final_rent_count < MIN_CSV_ANALOGS

                if (
                    live_failure is None
                    and (need_postfilter_sale or need_postfilter_rent)
                ):
                    logger.info(
                        "🔁 Post-filter live top-up: после locality/area/radius осталось "
                        "недостаточно аналогов (sale=%s, rent=%s, min=%s). "
                        "Форсируем live-добор",
                        final_sale_count,
                        final_rent_count,
                        MIN_CSV_ANALOGS,
                    )
                    tier2_attempted = True
                    fresh_sale, fresh_rent = await _search_live_or_classify(
                        address=address,
                        area=area,
                        district=effective_district,
                        city=effective_city,
                        segment_key=normalized_segment_key,
                        lot_coords=lot_coords,
                        force_refresh=True,
                        offer_types=requested_offer_types,
                        search_mode=search_mode,
                    )
                    sale_csv = AnalogSearchService._merge_offers(sale_csv, fresh_sale)
                    rent_csv = AnalogSearchService._merge_offers(rent_csv, fresh_rent)
                    logger.info(
                        "📊 После post-filter top-up: %s sale, %s rent",
                        len(sale_csv),
                        len(rent_csv),
                    )
                    final_analogs = await _finalize_analogs(record_failures=True)
                else:
                    final_analogs = await _finalize_analogs(record_failures=True)
            else:
                final_analogs = await _finalize_analogs(record_failures=True)

            if not final_analogs and live_failure is not None:
                try:
                    historical_analogs = find_historical_analogs_by_address(
                        address=address,
                        radius_km=effective_radius,
                        district=effective_district,
                        street=effective_street,
                        city=effective_city,
                        segment_key=normalized_segment_key,
                        required_offer_types=requested_offer_types,
                    )
                except Exception:
                    logger.exception(
                        "Historical snapshot fallback failed; preserving live error"
                    )
                    raise live_failure
                historical_analogs = AnalogSearchService._filter_by_segment(
                    historical_analogs,
                    segment_key=normalized_segment_key,
                )
                sale_csv = [
                    AnalogSearchService._normalize_offer_pricing(offer)
                    for offer in historical_analogs
                    if getattr(offer, "type", "") == "sale"
                ]
                rent_csv = [
                    AnalogSearchService._normalize_offer_pricing(offer)
                    for offer in historical_analogs
                    if getattr(offer, "type", "") == "rent"
                ]
                if search_trace is not None:
                    snapshot_dates = sorted(
                        {
                            getattr(offer, "source_snapshot_date", "")
                            for offer in historical_analogs
                            if getattr(offer, "source_snapshot_date", "")
                        }
                    )
                    search_trace.add(
                        "historical_fallback",
                        "🗄️",
                        "Исторический CSV fallback",
                        count_out=len(historical_analogs),
                        detail=",".join(snapshot_dates),
                    )
                final_analogs = await _finalize_analogs(record_failures=True)
                try:
                    historical_limit = max(
                        1,
                        int(
                            CONFIG.get("historical_fallback_limit_per_type", 5)
                            or 5
                        ),
                    )
                except (TypeError, ValueError):
                    historical_limit = 5
                historical_counts = {"sale": 0, "rent": 0}
                limited_historical: List[Offer] = []
                for offer in final_analogs:
                    offer_type = getattr(offer, "type", "")
                    if (
                        historical_counts.get(offer_type, historical_limit)
                        >= historical_limit
                    ):
                        continue
                    historical_counts[offer_type] += 1
                    limited_historical.append(offer)
                final_analogs = limited_historical
                if not final_analogs:
                    raise live_failure

            if final_analogs:
                analog_trace = [
                    {
                        "id": getattr(offer, "id", ""),
                        "type": getattr(offer, "type", ""),
                        "source": getattr(offer, "source", "") or "unknown",
                        "address": getattr(offer, "address", ""),
                        "district": getattr(offer, "district", ""),
                        "area": round(float(getattr(offer, "area", 0) or 0), 2),
                        "price": round(float(getattr(offer, "price", 0) or 0), 2),
                        "distance_km": round(float(getattr(offer, "distance_to_lot", 0) or 0), 2),
                        "url": getattr(offer, "url", ""),
                        "search_url": getattr(offer, "search_url", ""),
                        "search_map_url": getattr(offer, "search_map_url", ""),
                    }
                    for offer in final_analogs[:10]
                ]
                logger.info(
                    "📦 Final analog trace: %s",
                    json.dumps(analog_trace, ensure_ascii=False),
                )
                logger.info(f"✅ Найдено {len(final_analogs)} аналогов для {address[:50]}")

                # Сохраняем финальный список в SearchTrace для per-offer листинга
                if search_trace is not None:
                    search_trace.final_offers = list(final_analogs)
                    search_trace.add("final", "✅", "Итого аналогов", count_out=len(final_analogs))

                return final_analogs

            logger.warning(
                f"Аналоги не найдены для '{address[:50]}'. "
                f"Включите live_analog_search в config.yaml или обновите CSV."
            )
            AnalogSearchService._record_regression_case(
                reason="no_analogs_after_tier_search",
                address=address,
                radius_km=effective_radius,
                district=effective_district,
                street=effective_street,
                city=effective_city,
                area=area,
                sale_count=len(sale_csv),
                rent_count=len(rent_csv),
            )
            return []

        except Exception as e:
            if isinstance(
                e,
                (CianAccessBlockedError, ChromeStartupError, LiveSearchTimeoutError),
            ):
                logger.error(
                    "❌ Live CIAN завершился классифицированной ошибкой; "
                    "отдаём её вызывающему flow"
                )
                raise
            logger.exception(f"Ошибка поиска аналогов для {address}: {e}")
            AnalogSearchService._record_regression_case(
                reason="analog_search_exception",
                address=address,
                radius_km=effective_radius if 'effective_radius' in locals() else DEFAULT_RADIUS_KM,
                district=effective_district if 'effective_district' in locals() else district,
                street=effective_street if 'effective_street' in locals() else street,
                city=effective_city if 'effective_city' in locals() else city,
                area=area,
                extra={"error": str(e)},
            )
            return []
    
    @staticmethod
    async def _compute_distances(
        offers: List[Offer],
        lot_coords: tuple,
    ) -> List[Offer]:
        """
        Вычисляет haversine-расстояние от координат пользователя
        до каждого оффера (геокодируя адрес оффера).
        
        Args:
            offers: Список офферов
            lot_coords: (lon, lat) координаты пользователя
        
        Returns:
            Тот же список с заполненным distance_to_lot
        """
        import asyncio
        from core.geocoder import geocoder_service, haversine_distance
        
        user_lon, user_lat = lot_coords
        
        pending = [offer for offer in offers if not getattr(offer, "distance_to_lot", 0.0)]
        if not pending:
            return offers

        # В строгом режиме считаем дистанции для всех офферов, иначе часть из них
        # будет отброшена как "unknown distance" без попытки backfill.
        if RADIUS_DROP_UNKNOWN_DISTANCE:
            to_geocode = pending
        else:
            to_geocode = pending[:MAX_OFFERS_TO_GEOCODE]
        
        async def _geocode_one(offer: Offer):
            try:
                coords = await geocoder_service.geocode_address_for_distance(offer.address)
                if coords:
                    o_lat, o_lon = coords
                    offer.distance_to_lot = round(
                        haversine_distance(user_lat, user_lon, o_lat, o_lon), 2
                    )
                    offer.distance_is_known = True
                    logger.debug(
                        f"📏 {offer.address[:40]} → {offer.distance_to_lot} км"
                    )
            except Exception as e:
                logger.debug(f"Не удалось геокодировать {offer.address[:40]}: {e}")
        
        # Параллельный геокодинг (до 5 одновременно)
        semaphore = asyncio.Semaphore(5)
        
        async def _geocode_with_sem(offer):
            async with semaphore:
                await _geocode_one(offer)
        
        await asyncio.gather(*[_geocode_with_sem(o) for o in to_geocode])
        
        geocoded = sum(
            1
            for o in to_geocode
            if getattr(o, "distance_is_known", False)
            or getattr(o, "distance_to_lot", 0.0) > 0
        )
        logger.info(f"📏 Геокодировано расстояний: {geocoded}/{len(to_geocode)}")
        if geocoded == 0 and to_geocode:
            logger.warning(
                "⚠️ Не удалось вычислить расстояния ни для одного аналога. "
                "Проверьте геокодер и runtime-секреты."
            )
        
        return offers

    @staticmethod
    def _filter_by_radius(offers: List[Offer], radius_km: float) -> List[Offer]:
        """
        Жёстко отбрасывает аналоги с известным расстоянием > radius_km.

        По умолчанию офферы без вычисленного расстояния отбрасываются
        (`radius_drop_unknown_distance: true`), чтобы не пропускать дальние объекты.
        """
        if radius_km is None or radius_km <= 0:
            return offers

        filtered: List[Offer] = []
        dropped_far = 0
        unknown_distance = 0
        dropped_unknown = 0

        for offer in offers:
            try:
                distance = float(getattr(offer, "distance_to_lot", 0.0) or 0.0)
            except (TypeError, ValueError):
                distance = 0.0
            distance_is_known = bool(
                getattr(offer, "distance_is_known", False) or distance > 0
            )

            if distance > 0 and distance > radius_km:
                dropped_far += 1
                continue

            if not distance_is_known:
                unknown_distance += 1
                if RADIUS_DROP_UNKNOWN_DISTANCE:
                    dropped_unknown += 1
                    continue

            filtered.append(offer)

        if dropped_far or dropped_unknown:
            logger.info(
                f"📏 Radius filter: отброшено {dropped_far} офферов дальше {radius_km} км; "
                f"без расстояния: {unknown_distance}, отфильтровано без расстояния: {dropped_unknown}"
            )

        return filtered

    @staticmethod
    def _should_use_sparse_mo_radius_fallback(city: str, segment_key: str) -> bool:
        if not MO_SPARSE_RADIUS_FALLBACK_ENABLED:
            return False
        normalized_segment = AnalogSearchService.normalize_segment_key(segment_key)
        if normalized_segment not in SPARSE_MO_SEGMENT_KEYS:
            return False
        city_norm = AnalogSearchService._normalize_locality(city)
        if not city_norm:
            return False
        if city_norm in {"москва", "московская область", "московская_область"}:
            return False
        return True

    @staticmethod
    def _recover_sparse_mo_radius_candidates(
        offers: List[Offer],
        *,
        current_offers: Optional[List[Offer]] = None,
        city: str,
        segment_key: str,
        radius_km: float,
        target_area: float,
        min_count: int = 0,
    ) -> List[Offer]:
        if not AnalogSearchService._should_use_sparse_mo_radius_fallback(city, segment_key):
            return []

        city_norm = AnalogSearchService._normalize_locality(city)
        if city_norm in MO_DENSE_CITIES:
            fallback_radius_km = max(radius_km, MO_DENSE_CITIES_RADIUS_KM)
        else:
            fallback_radius_km = max(radius_km, MO_SPARSE_RADIUS_FALLBACK_KM)
        existing: List[Offer] = list(current_offers or [])
        existing_ids = {
            AnalogSearchService._offer_identity_key(offer)
            for offer in existing
        }
        candidates: List[Offer] = []
        for offer in offers:
            try:
                distance = float(getattr(offer, "distance_to_lot", 0.0) or 0.0)
            except (TypeError, ValueError):
                distance = 0.0
            if distance <= 0 or distance > fallback_radius_km:
                continue
            if AnalogSearchService._offer_identity_key(offer) in existing_ids:
                continue
            if distance <= radius_km:
                continue
            candidates.append(offer)

        needed = max(0, (min_count or 0) - len(existing))
        if min_count <= 0:
            needed = MO_SPARSE_RADIUS_FALLBACK_LIMIT
        if not candidates:
            return existing

        candidates.sort(
            key=lambda offer: (
                float(getattr(offer, "distance_to_lot", 0.0) or 0.0),
                abs(float(getattr(offer, "area", 0.0) or 0.0) - target_area),
            )
        )
        limit = min(MO_SPARSE_RADIUS_FALLBACK_LIMIT, needed)
        if limit <= 0:
            return existing
        limited = candidates[:limit]
        recovered = existing + limited
        logger.info(
            "🪂 Sparse МО fallback: после strict radius %.1f км осталось %s, добираем %s "
            "ближайших аналогов сегмента '%s' в радиусе до %.1f км",
            radius_km,
            len(existing),
            len(limited),
            AnalogSearchService.normalize_segment_key(segment_key),
            fallback_radius_km,
        )
        return recovered

    @staticmethod
    def _normalize_offer_address(address: str) -> str:
        address = (address or "").lower().replace("ё", "е")
        replacements = {
            "просп.": "проспект",
            "пр-т": "проспект",
            "пр-кт": "проспект",
            "ул.": "улица",
            "пер.": "переулок",
            "ш.": "шоссе",
        }
        for old, new in replacements.items():
            address = address.replace(old, new)
        address = re.sub(r"[^\w\s/-]", " ", address)
        address = re.sub(r"\s+", " ", address).strip()
        return address

    @staticmethod
    def _offer_identity_key(offer: Offer) -> str:
        offer_id = str(getattr(offer, "id", "") or "").strip()
        offer_url = str(getattr(offer, "url", "") or "").strip().lower().rstrip("/")
        offer_type = str(getattr(offer, "type", "") or "").strip().lower()

        if offer_id:
            return f"id:{offer_type}:{offer_id}"
        if offer_url:
            return f"url:{offer_type}:{offer_url}"

        area = float(getattr(offer, "area", 0.0) or 0.0)
        price = float(getattr(offer, "price", 0.0) or 0.0)
        address = AnalogSearchService._normalize_offer_address(
            getattr(offer, "address", "")
        )
        return f"fallback:{offer_type}:{address}:{round(area, 2)}:{round(price, 2)}"

    @staticmethod
    def _merge_offers(existing: List[Offer], incoming: List[Offer]) -> List[Offer]:
        """Мержит наборы офферов, давая более качественным live-данным вытеснить stale CSV/cache."""
        merged: List[Offer] = []
        index_by_key: dict[str, int] = {}

        for offer in [*existing, *incoming]:
            normalized = AnalogSearchService._normalize_offer_pricing(offer)
            key = AnalogSearchService._offer_identity_key(normalized)
            if key in index_by_key:
                idx = index_by_key[key]
                merged[idx] = AnalogSearchService._choose_better_offer(
                    merged[idx],
                    normalized,
                )
                continue

            index_by_key[key] = len(merged)
            merged.append(normalized)

        return merged

    @staticmethod
    def _choose_better_offer(current: Offer, candidate: Offer) -> Offer:
        current = AnalogSearchService._normalize_offer_pricing(current)
        candidate = AnalogSearchService._normalize_offer_pricing(candidate)
        current_valid = AnalogSearchService._is_offer_valid(current)
        candidate_valid = AnalogSearchService._is_offer_valid(candidate)

        if candidate_valid and not current_valid:
            return candidate
        if current_valid and not candidate_valid:
            return current

        current_distance = float(getattr(current, "distance_to_lot", 0.0) or 0.0)
        candidate_distance = float(getattr(candidate, "distance_to_lot", 0.0) or 0.0)

        if candidate_distance > 0 and (current_distance <= 0 or candidate_distance < current_distance):
            return candidate
        if current_distance > 0 and candidate_distance <= 0:
            return current

        current_score = (
            bool(getattr(current, "url", "")),
            bool(getattr(current, "id", "")),
            bool(getattr(current, "title", "")),
            bool(getattr(current, "address", "")),
            bool(float(getattr(current, "price_per_sqm", 0.0) or 0.0) > 0),
            float(getattr(current, "area", 0.0) or 0.0),
            float(getattr(current, "price", 0.0) or 0.0),
            float(getattr(current, "price_per_sqm", 0.0) or 0.0),
        )
        candidate_score = (
            bool(getattr(candidate, "url", "")),
            bool(getattr(candidate, "id", "")),
            bool(getattr(candidate, "title", "")),
            bool(getattr(candidate, "address", "")),
            bool(float(getattr(candidate, "price_per_sqm", 0.0) or 0.0) > 0),
            float(getattr(candidate, "area", 0.0) or 0.0),
            float(getattr(candidate, "price", 0.0) or 0.0),
            float(getattr(candidate, "price_per_sqm", 0.0) or 0.0),
        )
        return candidate if candidate_score > current_score else current

    @staticmethod
    def _are_similar_duplicate(left: Offer, right: Offer) -> bool:
        if str(getattr(left, "type", "") or "").strip().lower() != str(
            getattr(right, "type", "") or ""
        ).strip().lower():
            return False

        left_address = AnalogSearchService._normalize_offer_address(
            getattr(left, "address", "")
        )
        right_address = AnalogSearchService._normalize_offer_address(
            getattr(right, "address", "")
        )
        if not left_address or left_address != right_address:
            return False

        left_area = float(getattr(left, "area", 0.0) or 0.0)
        right_area = float(getattr(right, "area", 0.0) or 0.0)
        if not left_area or not right_area:
            return False
        if abs(left_area - right_area) > SIMILAR_OFFER_AREA_TOLERANCE:
            return False

        left_price = float(getattr(left, "price", 0.0) or 0.0)
        right_price = float(getattr(right, "price", 0.0) or 0.0)
        if left_price > 0 and right_price > 0:
            price_gap_ratio = abs(left_price - right_price) / max(left_price, right_price)
            if price_gap_ratio > SIMILAR_OFFER_PRICE_TOLERANCE_RATIO:
                return False

        return True

    @staticmethod
    def _deduplicate_offers(offers: List[Offer]) -> List[Offer]:
        """
        Дедупликация аналогов.

        1. Убираем точные дубли по ID/URL.
        2. Убираем клоны с разными ID, если совпадают:
           type + нормализованный address + почти та же площадь + почти та же цена.

        Нужна, чтобы в выдаче не было дублей карточек/ссылок.
        """
        unique_exact: List[Offer] = []
        exact_idx_by_key: dict[str, int] = {}
        duplicates_exact = 0

        for offer in offers:
            offer = AnalogSearchService._normalize_offer_pricing(offer)
            key = AnalogSearchService._offer_identity_key(offer)

            if key in exact_idx_by_key:
                duplicates_exact += 1
                idx = exact_idx_by_key[key]
                unique_exact[idx] = AnalogSearchService._choose_better_offer(
                    unique_exact[idx],
                    offer,
                )
                continue

            exact_idx_by_key[key] = len(unique_exact)
            unique_exact.append(offer)

        unique: List[Offer] = []
        similar_duplicates = 0
        for offer in unique_exact:
            duplicate_idx = None
            for idx, existing in enumerate(unique):
                if AnalogSearchService._are_similar_duplicate(existing, offer):
                    duplicate_idx = idx
                    break

            if duplicate_idx is None:
                unique.append(offer)
                continue

            unique[duplicate_idx] = AnalogSearchService._choose_better_offer(
                unique[duplicate_idx],
                offer,
            )
            similar_duplicates += 1

        total_duplicates = duplicates_exact + similar_duplicates
        if total_duplicates:
            logger.info(
                "🔁 Дедупликация аналогов: удалено дублей %s "
                "(точные=%s, похожие=%s)",
                total_duplicates,
                duplicates_exact,
                similar_duplicates,
            )

        return unique
    
    @staticmethod
    async def find_analogs_for_lot(
        lot: Lot,
        radius_km: float = None,
        district: str = "",
        city: str = "",
        lot_coords=None,
    ) -> List[Offer]:
        """
        Поиск аналогов для конкретного лота.

        Args:
            lot: Лот для которого ищем аналоги
            radius_km: Радиус поиска в км (если None, берётся из CONFIG)
            district: Район из геокодера
            city: Город из геокодера
            lot_coords: (lon, lat) координаты лота
            
        Returns:
            Список найденных аналогов
        """
        inferred_segment_key = AnalogSearchService.infer_segment_key_from_lot(lot)
        return await AnalogSearchService.find_analogs_for_address(
            address=lot.address,
            radius_km=radius_km,
            district=district,
            city=city,
            segment_key=inferred_segment_key,
            area=lot.area,
            lot_coords=lot_coords,
        )
    
    @staticmethod
    async def find_analogs_for_lot_uuid(lot_uuid: str, radius_km: float = None) -> List[Offer]:
        """
        ИСПРАВЛЕНО: Быстрый поиск аналогов с подробной отладкой
        """
        logger.info(f"🚀 Быстрый поиск аналогов для лота UUID: {lot_uuid}")
        
        try:
            # Сбрасываем счётчик геокодирований на новый запрос
            from parser.google_sheets import find_analogs_in_sheets_optimized, reset_geocode_counter
            reset_geocode_counter()
            
            # Проверяем что UUID не пустой
            if not lot_uuid or lot_uuid.strip() == "":
                logger.error("UUID лота пустой или None")
                return []
            
            logger.info(f"Ищем аналоги для UUID: '{lot_uuid}'")
            analogs = find_analogs_in_sheets_optimized(lot_uuid, radius_km)
            
            if analogs:
                # ДОБАВЛЕНО: Отладочная информация о ценах
                logger.info(f"✅ Найдено {len(analogs)} аналогов в базе для лота {lot_uuid}")
                
                # Проверяем первые несколько аналогов
                for i, analog in enumerate(analogs[:3]):
                    price_per_sqm = analog.price / analog.area if analog.area > 0 else 0
                    logger.info(f"   Аналог {i+1}: {analog.address[:50]}, "
                            f"{analog.area} м², {analog.price:,.0f} ₽, "
                            f"{price_per_sqm:,.0f} ₽/м², тип: {getattr(analog, 'type', 'unknown')}")
                
                return AnalogSearchService._sort_offers_by_relevance(analogs)
            else:
                logger.warning(f"❌ Аналоги в базе не найдены для лота {lot_uuid}")
                
                # ДОБАВЛЕНО: Fallback поиск через старую функцию
                logger.info("Пробуем альтернативный поиск...")
                from parser.google_sheets import find_analogs_in_sheets
                fallback_analogs = find_analogs_in_sheets(lot_uuid, radius_km)
                
                if fallback_analogs:
                    logger.info(f"✅ Найдено {len(fallback_analogs)} аналогов через fallback поиск")
                    return AnalogSearchService._sort_offers_by_relevance(fallback_analogs)
                else:
                    logger.warning("❌ Fallback поиск тоже не дал результатов")
                    return []
            
        except Exception as e:
            logger.error(f"❌ Ошибка поиска аналогов для лота UUID {lot_uuid}: {e}")
            import traceback
            logger.error(f"Трейсбек: {traceback.format_exc()}")
            return []

    @staticmethod
    def _sort_offers_by_relevance(offers: List[Offer]) -> List[Offer]:
        """Сортировка предложений по релевантности"""
        def relevance_score(offer: Offer) -> float:
            score = 0.0
            
            # Бонус за близость
            if hasattr(offer, 'distance_to_lot') and offer.distance_to_lot:
                distance_score = max(0, 50 - (offer.distance_to_lot * 10))
                score += distance_score
            
            # Бонус за тип предложения
            if hasattr(offer, 'type'):
                if offer.type == 'sale':
                    score += 30
                elif offer.type == 'rent':
                    score += 20
            
            # Бонус за разумную площадь
            if offer.area:
                if 50 <= offer.area <= 1000:
                    score += 20
                elif 20 <= offer.area <= 2000:
                    score += 10
            
            return score
        
        return sorted(offers, key=relevance_score, reverse=True)

    @staticmethod
    def _should_validate_offer_url(offer: Offer) -> bool:
        url = str(getattr(offer, "url", "") or "").strip().lower()
        return "cian.ru/" in url

    @staticmethod
    def _is_offer_url_active_sync(url: str) -> bool:
        """
        Проверяет, что карточка на CIAN не снята с публикации.

        Fail-open: при captcha/сетевой ошибке не выбрасываем оффер только из-за
        недоступности проверки.
        """
        if not url or "cian.ru/" not in url:
            return True

        try:
            from bs4 import BeautifulSoup

            from parser.chrome_singleton import ChromeSingleton
            from parser.cian_parser_v2 import CianParserV2

            chrome = ChromeSingleton()
            driver = chrome.get_driver()
            parser = CianParserV2(driver=driver)

            page_source = parser.get_page_with_driver(driver, url)
            if not page_source or len(page_source) < 500:
                logger.warning(
                    "⚠️ Final analog validation: пустая/слишком короткая страница для %s, "
                    "не считаем оффер снятым",
                    url,
                )
                return True

            if parser.has_captcha(page_source):
                logger.warning(
                    "⚠️ Final analog validation: captcha на %s, пропускаем проверку",
                    url,
                )
                return True

            offer_soup = BeautifulSoup(page_source, "lxml")
            return not CianParserV2._is_offer_unavailable(offer_soup)
        except Exception as e:
            logger.warning(
                "⚠️ Final analog validation error for %s: %s. "
                "Пропускаем оффер как потенциально валидный",
                url,
                e,
            )
            return True

    @staticmethod
    async def _filter_unpublished_final_offers(offers: List[Offer]) -> List[Offer]:
        if not offers:
            return offers

        if not bool(CONFIG.get("final_offer_validation_enabled", True)):
            return offers

        max_checks = int(CONFIG.get("final_offer_validation_max_checks", 12) or 12)
        if max_checks <= 0:
            return offers

        # При analog_search_live_only=true live-офферы только что распарсены —
        # повторная валидация через Chrome бессмысленна и вызывает contention на singleton.
        # Валидируем только кэш и CSV офферы (source != "live" и source != "map_api").
        live_only_mode = bool(CONFIG.get("analog_search_live_only", False))

        filtered: List[Offer] = []
        checked = 0
        dropped = 0

        for offer in offers:
            offer_source = getattr(offer, "source", "") or ""
            skip_validation = offer_source == "historical_csv" or (
                live_only_mode and offer_source in ("live", "map_api")
            )
            if not skip_validation and checked < max_checks and AnalogSearchService._should_validate_offer_url(offer):
                checked += 1
                is_active = await asyncio.to_thread(
                    AnalogSearchService._is_offer_url_active_sync,
                    getattr(offer, "url", ""),
                )
                if not is_active:
                    dropped += 1
                    logger.info(
                        "⛔ Final analog validation: снятое объявление исключено из выдачи: %s",
                        getattr(offer, "url", ""),
                    )
                    continue
            filtered.append(offer)

        if checked:
            logger.info(
                "🧪 Final analog validation: checked=%s, dropped_unpublished=%s, kept=%s",
                checked,
                dropped,
                len(filtered),
            )

        return filtered
    
    @staticmethod
    def filter_offers_by_criteria(offers: List[Offer], 
                                 min_area: Optional[float] = None,
                                 max_area: Optional[float] = None,
                                 offer_type: Optional[str] = None) -> List[Offer]:
        """
        Фильтрация предложений по дополнительным критериям
        
        Args:
            offers: Список предложений
            min_area: Минимальная площадь
            max_area: Максимальная площадь  
            offer_type: Тип предложения ('sale' или 'rent')
            
        Returns:
            Отфильтрованный список предложений
        """
        filtered = offers.copy()
        
        if min_area is not None:
            filtered = [o for o in filtered if o.area >= min_area]
        
        if max_area is not None:
            filtered = [o for o in filtered if o.area <= max_area]
        
        if offer_type is not None:
            filtered = [o for o in filtered if getattr(o, 'type', 'sale') == offer_type]
        
        return filtered
