import pytest
from bs4 import BeautifulSoup

from parser.cian_parser_v2 import CianParserV2
from parser.cian_parser_v2 import get_listing_links_wait_timeout


@pytest.fixture(scope="module")
def parser() -> CianParserV2:
    return CianParserV2(skip_driver_init=True)


@pytest.mark.parametrize(
    "page_source",
    [
        "<title>Captcha - база объявлений ЦИАН</title>",
        "<div>Обнаружен подозрительный трафик</div><span>cian_waf_block</span>",
        "<div>Вы не робот?</div>",
        "<div>Доступ ограничен</div>",
    ],
)
def test_has_captcha_detects_cian_waf_and_captcha_pages(
    parser: CianParserV2, page_source: str
) -> None:
    assert parser.has_captcha(page_source) is True


def test_extract_offer_links_accepts_current_commercial_href_shapes(
    parser: CianParserV2,
) -> None:
    soup = BeautifulSoup(
        """
        <a href="/sale/commercial/123456/">sale</a>
        """,
        "html.parser",
    )

    links = parser.extract_offer_links(soup)

    assert links == [
        "https://www.cian.ru/sale/commercial/123456",
    ]


@pytest.mark.parametrize(
    ("address", "expected_district", "expected_city"),
    [
        ("Москва, район Арбат, ул. Арбат, 10", "арбат", "москва"),
        ("Москва, Арбат, 10", "арбат", "москва"),
        ("г Москва, Бутырский район ул Руставели, дом 14 строение 11", "бутырский", "москва"),
        ("Москва, НАО, поселение Московский, микрорайон 1-й, д. 1", "московский", "москва"),
        (
            "Московская область, Люберцы, мкр. Люберцы 2015 2018, "
            "Зенино ЖК Самолет микрорайон, ул. Барыкина, 3",
            "люберцы",
            "люберцы",
        ),
        ("обл Московская, г Домодедово, мкр Северный, ул Советская, дом 50", "домодедово", "домодедово"),
        ("Московская область, г. Королев, проспект Космонавтов, 20А", "королёв", "королёв"),
        (
            "Московская область, Одинцовский городской округ, пос. Часцы, ш. Можайское, 131Бк5",
            "одинцово",
            "одинцово",
        ),
        (
            "Московская область, Химкинский городской округ, г. Химки, Юбилейный проспект, 1",
            "химки",
            "химки",
        ),
        (
            "Московская область, Ленинский городской округ, г. Видное, Белокаменное шоссе, 1",
            "видное",
            "видное",
        ),
        ("Люберцы, ул. Барыкина, 3", "люберцы", "люберцы"),
        ("г. Москва, улица Обручева, 27к1", "", "москва"),
    ],
)
def test_extract_district_and_city(parser: CianParserV2, address: str, expected_district: str, expected_city: str) -> None:
    district, city = parser.extract_district_and_city(address)
    assert district == expected_district
    assert city == expected_city


def test_create_search_url_uses_district_fallback_for_compact_moscow_address(parser: CianParserV2) -> None:
    address = "Москва, Арбат, 10"
    district, city = parser.extract_district_and_city(address)
    street = parser.extract_street_name(address) or ""

    url = parser.create_search_url(
        district=district,
        city=city,
        offer_type="sale",
        lot_area=120.0,
        street_name=street,
        page=1,
    )

    assert url is not None
    assert "district[0]=13" in url


@pytest.mark.parametrize(
    ("segment_key", "expected_office_type"),
    [
        ("office", "1"),
        ("retail", "2"),
        ("warehouse", "3"),
        ("industrial", "7"),
        ("building", "11"),
    ],
)
def test_create_search_url_uses_segment_specific_office_type(
    parser: CianParserV2,
    segment_key: str,
    expected_office_type: str,
) -> None:
    url = parser.create_search_url(
        district="арбат",
        city="москва",
        offer_type="sale",
        lot_area=120.0,
        street_name="",
        page=1,
        segment_key=segment_key,
    )

    assert url is not None
    assert "offer_type=offices" in url
    assert f"office_type[0]={expected_office_type}" in url


@pytest.mark.parametrize(
    ("deal_type", "expected_cat"),
    [
        ("sale", "commercialLandSale"),
        ("rent", "commercialLandRent"),
    ],
)
def test_create_search_url_uses_land_category_instead_of_office_type(
    parser: CianParserV2,
    deal_type: str,
    expected_cat: str,
) -> None:
    url = parser.create_search_url(
        district="арбат",
        city="москва",
        offer_type=deal_type,
        lot_area=120.0,
        street_name="",
        page=1,
        segment_key="land",
    )

    assert url is not None
    assert "offer_type=offices" in url
    assert f"cats[0]={expected_cat}" in url
    assert "office_type[0]" not in url


def test_create_search_url_supports_moscow_oblast_region_fallback(
    parser: CianParserV2,
) -> None:
    url = parser.create_search_url(
        district="",
        city="московская_область",
        offer_type="sale",
        lot_area=1200.0,
        street_name="",
        page=1,
        segment_key="warehouse",
    )

    assert url is not None
    assert "https://www.cian.ru/cat.php?" in url
    assert "region=4593" in url
    assert "office_type[0]=3" in url


def test_create_search_url_refuses_unsupported_segment_without_office_fallback(
    parser: CianParserV2,
) -> None:
    url = parser.create_search_url(
        district="арбат",
        city="москва",
        offer_type="sale",
        lot_area=120.0,
        street_name="",
        page=1,
        segment_key="other",
    )

    assert url is None


def test_get_listing_links_wait_timeout_uses_sparse_profile_for_mo_non_office() -> None:
    timeout = get_listing_links_wait_timeout(
        "https://domodedovo.cian.ru/cat.php?deal_type=sale&engine_version=2&offer_type=offices&office_type[0]=7&region=1760"
    )

    assert timeout == 18


def test_get_listing_links_wait_timeout_keeps_default_profile_for_moscow_office() -> None:
    timeout = get_listing_links_wait_timeout(
        "https://www.cian.ru/cat.php?deal_type=sale&engine_version=2&offer_type=offices&office_type[0]=1&region=1"
    )

    assert timeout == 30


@pytest.mark.parametrize(
    ("address", "expected_street"),
    [
        ("Москва, Тверская, 12", "Тверская"),
        ("Люберцы, Барыкина, 3", "Барыкина"),
        ("Москва, Арбат, 10", None),
        ("Россия, Московская область, городской округ Балашиха, деревня Пуршево", None),
        ("Московская область, Подольск городской округ, д. Бяконтово", None),
        (
            "Московская область, Домодедово городской округ, д. Коченягино, "
            "Индустриальный парк Коченягино промышленная зона",
            None,
        ),
    ],
)
def test_extract_street_name_compact_addresses(parser: CianParserV2, address: str, expected_street: str | None) -> None:
    assert parser.extract_street_name(address) == expected_street


def test_extract_offer_pricing_rent_prefers_monthly_total_and_normalizes_annual_ppsm(
    parser: CianParserV2,
) -> None:
    soup = BeautifulSoup(
        """
        <div>
            <div>165 000 ₽/мес.</div>
            <div>Цена за метр 32 836 ₽ в год</div>
        </div>
        """,
        "html.parser",
    )

    price, price_per_sqm = parser._extract_offer_pricing(
        {
            "priceTotalRur": 165,
            "pricePerMeterRur": 32_836,
        },
        soup,
        offer_type="rent",
        area=60.3,
    )

    assert price == pytest.approx(165_000.0)
    assert price_per_sqm == pytest.approx(165_000.0 / 60.3, rel=1e-3)


def test_extract_offer_pricing_rent_derives_monthly_total_from_annual_ppsm_when_needed(
    parser: CianParserV2,
) -> None:
    soup = BeautifulSoup("<div>Цена за метр 32 836 ₽ в год</div>", "html.parser")

    price, price_per_sqm = parser._extract_offer_pricing(
        {
            "pricePerMeterRur": 32_836,
        },
        soup,
        offer_type="rent",
        area=60.3,
    )

    assert price_per_sqm == pytest.approx(32_836 / 12.0, rel=1e-3)
    assert price == pytest.approx((32_836 / 12.0) * 60.3, rel=1e-3)


@pytest.mark.parametrize(
    ("html", "expected_area"),
    [
        ('<title>Продажа коммерческого участка 6 сот.</title>', 600.0),
        ('<meta property="og:title" content="Участок 1,2 га" />', 12000.0),
        ('<div class="area-value">Площадь участка 8 соток</div>', 800.0),
    ],
)
def test_extract_area_supports_land_units(parser: CianParserV2, html: str, expected_area: float) -> None:
    soup = BeautifulSoup(html, "html.parser")

    assert parser.extract_area_smart(soup, {}) == pytest.approx(expected_area)
