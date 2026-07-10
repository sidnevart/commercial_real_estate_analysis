"""
Unit-тесты для bot/search_trace.py и нормализации ключей offers_cache.py.

Проверяет:
  - _offer_via_label для всех 4 типов source
  - render_telegram: пустая трасса → пустая строка
  - render_telegram: полная трасса строит <tg-spoiler>
  - render_telegram: обрезает список до 20 офферов и добавляет «… ещё N»
  - offers_cache._generate_search_key: нормализация «г. Москва» == «Москва»
  - offers_cache.Offer cache round-trip: original_source не перезаписывается
"""
import hashlib
import sys
from pathlib import Path

import pytest

# ── путь к корню проекта ──────────────────────────────────────────────────────
PROJECT_ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


# ── helpers ───────────────────────────────────────────────────────────────────

def _make_offer(
    offer_id: str = "123",
    source: str = "live",
    fallback_strategy: str = "",
    original_source: str = "",
    url: str = "https://www.cian.ru/rent/commercial/123/",
    area: float = 85.0,
    distance_to_lot: float = 0.5,
    price_per_sqm: float = 280_000.0,
    lot_uuid: str = "test-uuid",
):
    """Создаёт минимальный Offer с нужными полями."""
    from core.models import Offer

    return Offer(
        id=offer_id,
        title="Test",
        address="Москва, ул. Тверская, 12",
        area=area,
        price=area * price_per_sqm,
        url=url,
        type="rent",
        lot_uuid=lot_uuid,
        source=source,
        fallback_strategy=fallback_strategy,
        original_source=original_source,
        distance_to_lot=distance_to_lot,
        price_per_sqm=price_per_sqm,
    )


# ══════════════════════════════════════════════════════════════════════════════
# 1. _offer_via_label
# ══════════════════════════════════════════════════════════════════════════════

class TestOfferViaLabel:
    """Ярлык источника оффера."""

    def setup_method(self):
        from bot.search_trace import _offer_via_label
        self.label_fn = _offer_via_label

    def test_map_api(self):
        offer = _make_offer(source="map_api")
        assert self.label_fn(offer) == "🗺️ map_api"

    def test_csv(self):
        offer = _make_offer(source="csv")
        assert self.label_fn(offer) == "📂 CSV"

    def test_historical_csv_includes_snapshot_date(self):
        offer = _make_offer(source="historical_csv")
        offer.source_snapshot_date = "2025-07-15"

        assert self.label_fn(offer) == "🗄️ архив (2025-07-15)"

    def test_live_no_fallback(self):
        offer = _make_offer(source="live", fallback_strategy="")
        assert self.label_fn(offer) == "🔄 cat.php"

    def test_live_with_fallback(self):
        offer = _make_offer(source="live", fallback_strategy="city_wide")
        assert self.label_fn(offer) == "🔄 cat.php (city_wide)"

    def test_cache_with_original(self):
        offer = _make_offer(source="offers_cache", original_source="live")
        label = self.label_fn(offer)
        assert label == "📦 кэш (orig: live)"

    def test_cache_without_original(self):
        offer = _make_offer(source="offers_cache", original_source="")
        label = self.label_fn(offer)
        assert "кэш" in label
        assert "?" in label

    def test_unknown_source(self):
        offer = _make_offer(source="something_new")
        assert self.label_fn(offer) == "something_new"

    def test_empty_source(self):
        offer = _make_offer(source="")
        assert self.label_fn(offer) == "?"


# ══════════════════════════════════════════════════════════════════════════════
# 2. SearchTrace.render_telegram
# ══════════════════════════════════════════════════════════════════════════════

class TestSearchTraceRender:
    """render_telegram() корректно строит HTML-спойлер."""

    def setup_method(self):
        from bot.search_trace import SearchTrace
        self.SearchTrace = SearchTrace

    def test_empty_trace_returns_empty_string(self):
        trace = self.SearchTrace()
        assert trace.render_telegram() == ""

    def test_trace_with_only_events_returns_spoiler(self):
        trace = self.SearchTrace()
        trace.add("geocode", "📍", "Геокод: Москва, Тверская 12")
        rendered = trace.render_telegram()
        assert rendered.startswith("<tg-spoiler>")
        assert rendered.endswith("</tg-spoiler>")
        assert "Геокод" in rendered

    def test_trace_with_offers_shows_links(self):
        trace = self.SearchTrace()
        trace.add("geocode", "📍", "Геокод: ОК")
        offer = _make_offer(
            source="live",
            url="https://www.cian.ru/rent/commercial/999/",
            offer_id="999",
        )
        trace.final_offers = [offer]
        rendered = trace.render_telegram()
        assert "https://www.cian.ru/rent/commercial/999/" in rendered
        assert "cat.php" in rendered

    def test_truncates_to_20_offers(self):
        from bot.search_trace import MAX_OFFERS_IN_TRACE
        trace = self.SearchTrace()
        # Создаём MAX_OFFERS_IN_TRACE + 5 офферов
        n_extra = 5
        for i in range(MAX_OFFERS_IN_TRACE + n_extra):
            trace.final_offers.append(
                _make_offer(offer_id=str(i), source="live", url=f"https://www.cian.ru/rent/commercial/{i}/")
            )
        rendered = trace.render_telegram()
        # В выводе должно быть "… ещё 5"
        assert f"… ещё {n_extra}" in rendered
        # Не должно быть ссылки на 21-й (индекс 20) оффер — id="20"
        assert f"№{MAX_OFFERS_IN_TRACE}" not in rendered

    def test_exactly_20_offers_no_truncation_message(self):
        from bot.search_trace import MAX_OFFERS_IN_TRACE
        trace = self.SearchTrace()
        for i in range(MAX_OFFERS_IN_TRACE):
            trace.final_offers.append(
                _make_offer(offer_id=str(i), source="live")
            )
        rendered = trace.render_telegram()
        assert "… ещё" not in rendered

    def test_char_limit_respected(self):
        trace = self.SearchTrace()
        # Добавляем много событий с длинным текстом
        for i in range(200):
            trace.add("filter", "🔻", f"Фильтр шаг {i} " + "x" * 50)
        rendered = trace.render_telegram()
        # Telegram limit 4096, наш лимит 3900 + теги
        assert len(rendered) <= 4096

    def test_spoiler_wraps_correctly(self):
        trace = self.SearchTrace()
        trace.add("cache", "📦", "Кэш: промах")
        rendered = trace.render_telegram()
        # Должен быть ровно один открывающий и один закрывающий тег
        assert rendered.count("<tg-spoiler>") == 1
        assert rendered.count("</tg-spoiler>") == 1

    def test_elapsed_shown(self):
        import time
        trace = self.SearchTrace()
        time.sleep(0.01)  # небольшая задержка чтобы elapsed > 0
        trace.add("geocode", "📍", "Геокод: ОК")
        rendered = trace.render_telegram()
        assert "с)" in rendered  # "Трассировка поиска (Nс)"

    def test_offer_without_url_shows_id_only(self):
        trace = self.SearchTrace()
        trace.add("geocode", "📍", "Геокод: ОК")
        offer = _make_offer(offer_id="777", url="", source="csv")
        trace.final_offers = [offer]
        rendered = trace.render_telegram()
        assert "№777" in rendered
        # Нет тега <a href=
        assert 'href=""' not in rendered

    def test_map_api_source_in_per_offer_list(self):
        trace = self.SearchTrace()
        offer = _make_offer(source="map_api", offer_id="555")
        trace.final_offers = [offer]
        rendered = trace.render_telegram()
        assert "map_api" in rendered

    def test_historical_offer_trace_omits_stale_listing_link(self):
        trace = self.SearchTrace()
        offer = _make_offer(
            source="historical_csv",
            offer_id="700",
            url="https://www.cian.ru/sale/commercial/700/",
        )
        offer.source_snapshot_date = "2025-07-15"
        trace.final_offers = [offer]

        rendered = trace.render_telegram()

        assert "🗄️ архив (2025-07-15)" in rendered
        assert "https://www.cian.ru/sale/commercial/700/" not in rendered

    def test_truncation_never_splits_anchor_tag(self):
        """
        Регрессия: при обрезке по лимиту символов нельзя разорвать <a href=…>.
        Раньше body[:3900] резал тег пополам → Telegram отвечал
        'can't parse entities: Unclosed start tag' и бот падал в «Ошибка анализа».
        """
        import re

        trace = self.SearchTrace()
        # Много событий с длинными HTML-ссылками, чтобы гарантированно превысить лимит
        for i in range(400):
            url = f"https://www.cian.ru/rent/commercial/{i:08d}/"
            trace.add(
                "filter", "🔻",
                f'Объявление {i}: <a href="{url}">очень длинная подпись объекта {i} ' + "y" * 40 + "</a>",
            )
        rendered = trace.render_telegram()

        # Тело реально было обрезано
        assert "…(обрезано)" in rendered
        # Уложились в Telegram limit
        assert len(rendered) <= 4096
        # Каждый открывающий <a имеет закрывающий > (тег не разорван)
        assert rendered.count("<a ") == rendered.count("</a>"), "разорван <a>…</a>"
        # Нет «висящего» <a без завершающего > до конца строки
        for m in re.finditer(r"<a\b", rendered):
            tail = rendered[m.start():]
            assert ">" in tail.split("\n", 1)[0], "открывающий тег <a без '>'"
        # Обёртка спойлера цела
        assert rendered.count("<tg-spoiler>") == 1
        assert rendered.count("</tg-spoiler>") == 1


# ══════════════════════════════════════════════════════════════════════════════
# 3. offers_cache — нормализация ключа
# ══════════════════════════════════════════════════════════════════════════════

class TestOffersCacheKeyNormalization:
    """Cache-key нормализует городской префикс г./г.о."""

    def setup_method(self):
        from parser.offers_cache import OffersCache
        self.cache = OffersCache.__new__(OffersCache)  # не инициализируем БД

    def _key(self, address: str, area: float = 100.0, offer_type: str = "rent", segment: str = "office") -> str:
        return self.cache._generate_search_key(address, area, offer_type, segment)

    def test_g_prefix_equals_no_prefix(self):
        k1 = self._key("г. Москва, Тверская 12")
        k2 = self._key("Москва, Тверская 12")
        assert k1 == k2, f"Keys differ: {k1!r} != {k2!r}"

    def test_g_space_prefix(self):
        k1 = self._key("г Москва, Ленина 5")
        k2 = self._key("Москва, Ленина 5")
        assert k1 == k2

    def test_go_prefix_equals_no_prefix(self):
        k1 = self._key("г.о. Балашиха, ул. Советская 1")
        k2 = self._key("Балашиха, ул. Советская 1")
        assert k1 == k2

    def test_same_address_different_case(self):
        k1 = self._key("МОСКВА, Тверская 12")
        k2 = self._key("москва, тверская 12")
        assert k1 == k2

    def test_different_addresses_differ(self):
        k1 = self._key("Москва, Тверская 12")
        k2 = self._key("Москва, Тверская 13")
        assert k1 != k2

    def test_different_areas_differ(self):
        k1 = self._key("Москва, Тверская 12", area=100.0)
        k2 = self._key("Москва, Тверская 12", area=200.0)
        assert k1 != k2

    def test_normalize_address_method_directly(self):
        from parser.offers_cache import OffersCache
        norm = OffersCache._normalize_address_for_key
        assert norm("г. Москва") == "москва"
        assert norm("г Москва") == "москва"
        assert norm("г.о. Балашиха") == "балашиха"
        assert norm("  г.о.  Люберцы  ") == "люберцы"


# ══════════════════════════════════════════════════════════════════════════════
# 4. offers_cache — round-trip сохраняет original_source
# ══════════════════════════════════════════════════════════════════════════════

class TestOffersCacheOriginalSource:
    """_dict_to_offer сохраняет original_source и не затирает 'live' → 'offers_cache'."""

    def setup_method(self):
        from parser.offers_cache import OffersCache
        self.cache = OffersCache.__new__(OffersCache)

    def _dict_to_offer(self, data: dict, search_key: str = "test_key"):
        return self.cache._dict_to_offer(data, search_key=search_key)

    def test_original_source_preserved(self):
        data = {
            "id": "abc",
            "title": "Test",
            "address": "Москва",
            "area": 100.0,
            "price": 10_000_000.0,
            "url": "https://cian.ru/rent/commercial/abc/",
            "type": "rent",
            "lot_uuid": "test-uuid",
            "source": "live",
        }
        offer = self._dict_to_offer(data)
        # source в объекте должен быть 'offers_cache' (из кэша)
        assert offer.source == "offers_cache"
        # original_source должен быть 'live'
        assert offer.original_source == "live"

    def test_cache_key_set(self):
        data = {
            "id": "xyz",
            "title": "X",
            "address": "Балашиха",
            "area": 50.0,
            "price": 5_000_000.0,
            "url": "https://cian.ru/rent/commercial/xyz/",
            "type": "rent",
            "lot_uuid": "u2",
            "source": "map_api",
        }
        offer = self._dict_to_offer(data, search_key="my_cache_key")
        assert offer.cache_key == "my_cache_key"
        assert offer.original_source == "map_api"

    def test_fallback_strategy_preserved(self):
        data = {
            "id": "fbs",
            "title": "Fallback",
            "address": "МО",
            "area": 200.0,
            "price": 20_000_000.0,
            "url": "https://cian.ru/rent/commercial/fbs/",
            "type": "rent",
            "lot_uuid": "u3",
            "source": "live",
            "fallback_strategy": "city_wide",
        }
        offer = self._dict_to_offer(data)
        assert offer.fallback_strategy == "city_wide"

    def test_missing_original_source_defaults_to_empty(self):
        data = {
            "id": "noo",
            "title": "No orig",
            "address": "Москва",
            "area": 80.0,
            "price": 8_000_000.0,
            "url": "",
            "type": "rent",
            "lot_uuid": "u4",
            # нет поля 'source'
        }
        offer = self._dict_to_offer(data)
        # Оба — пустые строки / дефолт
        assert offer.original_source == ""
        assert offer.cache_key == "test_key"
