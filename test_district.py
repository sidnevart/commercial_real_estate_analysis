import logging
import re
import json
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

@dataclass
class DistrictTestResult:
    """Результат теста района"""
    address: str
    extracted_district: str
    extracted_city: str
    strategy: str
    district_id: Optional[int]
    subdomain: Optional[str]
    search_url: str
    explanation: str
    success: bool

class DistrictSearchTesterAPI:
    """Тестировщик логики поиска по районам с статичным маппингом"""
    
    def __init__(self):
        self.test_addresses = [
            "г Москва, вн.тер.г. муниципальный округ Филевский парк, б-р Филёвский, дом 24 к. 1",
            "г Москва, вн.тер.г. муниципальный округ Бескудниковский, ул Дубнинская, дом 53 к. 2",
            "г Москва, вн.тер.г. муниципальный округ Таганский, пер Новоспасский, дом 3 к. 1",
            "г Москва, вн.тер.г. муниципальный округ Свиблово, проезд Берингов, дом 1",
            "г Москва, вн.тер.г. муниципальный округ Бутырский, ул Руставели, дом 15",
            "г Москва, вн.тер.г. муниципальный округ Крюково, г Зеленоград, дом 1821",
            "г Москва, вн.тер.г. муниципальный округ Хамовники, ул Волхонка, дом 9 стр. 2",
            "обл Московская, м.о. Егорьевск, г Егорьевск, ул Советская, дом 120",
            "обл Московская, м.о. Егорьевск, п Шувое, ул Советская, дом 25 стр. 1",
            "обл Московская, м.о. Егорьевск, д Алексино-Шатур",
            "г Москва вн.тер.г. муниципальный округ Басманный, бульвар Чистопрудный, дом 2",
            "г Москва, вн.тер.г. муниципальный округ Внуково, п Детского дома Молодая Гвардия, дом 2",
            "г Москва, вн.тер.г. муниципальный округ Замоскворечье, ул Садовническая, дом 27 стр. 8",
            "г Москва, вн.тер.г. муниципальный округ Зюзино, ул Болотниковская, дом 13",
            "г Москва, вн.тер.г. муниципальный округ Академический, ул Кржижановского, дом 5 к. 2",
            "г Москва, вн.тер.г. муниципальный округ Раменки, ул Столетова, дом 8",
            "г Москва, вн.тер.г. муниципальный округ Черемушки, ул Херсонская, дом 41",
            "г Москва, вн.тер.г. муниципальный округ Ново-Переделкино, ул Чоботовская, дом 2 к. 2",
            "г Москва, вн.тер.г. муниципальный округ Таганский, пер 1-й Гончарный, дом 7",
            "г Москва, вн.тер.г. муниципальный округ Капотня, кв-л Капотня 2-й, дом 11",
            "г Москва, вн.тер.г. муниципальный округ Сокол, пр-кт Ленинградский, дом 75Б",
            "г Москва, вн.тер.г. муниципальный округ Соколиная гора, пр-кт Будённого, дом 17",
            "г Москва, вн.тер.г. муниципальный округ Обручевский, ул Профсоюзная, дом 64 к. 2",
            "г Москва, вн.тер.г. муниципальный округ Сокольники, ул Стромынка, дом 5",
        ]
        
        # Инициализируем маппинг районов
        self.moscow_districts = {}
        self.load_moscow_districts_from_static_data()
        
        # Города МО остаются статичными
        self.mo_cities = {
            'балашиха': {'subdomain': 'balashikha', 'region_id': 1752},
            'люберцы': {'subdomain': 'lyubertsy', 'region_id': 1753},
            'красногорск': {'subdomain': 'krasnogorsk', 'region_id': 1754},
            'одинцово': {'subdomain': 'odintsovo', 'region_id': 1755},
            'королёв': {'subdomain': 'korolev', 'region_id': 1756},
            'мытищи': {'subdomain': 'mitishy', 'region_id': 1757},
            'химки': {'subdomain': 'khimki', 'region_id': 1758},
            'подольск': {'subdomain': 'podolsk', 'region_id': 1759},
            'домодедово': {'subdomain': 'domodedovo', 'region_id': 1760},
            'щёлково': {'subdomain': 'schelkovo', 'region_id': 1761},
            'егорьевск': {'subdomain': 'egorievsk', 'region_id': 1762},
            'серпухов': {'subdomain': 'serpukhov', 'region_id': 1763},
            'электросталь': {'subdomain': 'elektrostal', 'region_id': 1764},
            'коломна': {'subdomain': 'kolomna', 'region_id': 1765},
            'жуковский': {'subdomain': 'zhukovsky', 'region_id': 1766},
            'орехово-зуево': {'subdomain': 'orekhovo-zuevo', 'region_id': 1767},
            'ногинск': {'subdomain': 'noginsk', 'region_id': 1768},
            'клин': {'subdomain': 'klin', 'region_id': 1769},
            'воскресенск': {'subdomain': 'voskresensk', 'region_id': 1770},
            'дмитров': {'subdomain': 'dmitrov', 'region_id': 1771},
            'пушкино': {'subdomain': 'pushkino', 'region_id': 1772},
            'реутов': {'subdomain': 'reutov', 'region_id': 1773},
            'долгопрудный': {'subdomain': 'dolgoprudny', 'region_id': 1774},
            'видное': {'subdomain': 'vidnoe', 'region_id': 1775},
        }
    
    def load_moscow_districts_from_static_data(self) -> None:
        """Загружает районы Москвы из статичных данных API CIAN"""
        logger.info("🔍 Загрузка районов Москвы из статичных данных...")
        
        # Данные из API CIAN (ваш JSON)
        cian_districts_data = [
            {"id":4,"name":"ЦАО","type":"Okrug","childs":[{"id":13,"name":"Арбат","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":14,"name":"Басманный","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":15,"name":"Замоскворечье","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":16,"name":"Красносельский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":17,"name":"Мещанский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":18,"name":"Пресненский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":19,"name":"Таганский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":20,"name":"Тверской","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":21,"name":"Хамовники","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":22,"name":"Якиманка","type":"Raion","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":"center","name":None}},
            {"id":5,"name":"САО","type":"Okrug","childs":[{"id":23,"name":"Аэропорт","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":24,"name":"Беговой","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":25,"name":"Бескудниковский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":26,"name":"Войковский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":27,"name":"Восточное Дегунино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":28,"name":"Головинский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":29,"name":"Дмитровский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":30,"name":"Западное Дегунино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":31,"name":"Коптево","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":32,"name":"Левобережный","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":33,"name":"Молжаниновский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":34,"name":"Савеловский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":35,"name":"Сокол","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":36,"name":"Тимирязевский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":37,"name":"Ховрино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":38,"name":"Хорошевский","type":"Raion","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":"n","name":None}},
            {"id":6,"name":"СВАО","type":"Okrug","childs":[{"id":39,"name":"Алексеевский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":40,"name":"Алтуфьевский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":41,"name":"Бабушкинский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":42,"name":"Бибирево","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":43,"name":"Бутырский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":44,"name":"Лианозово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":45,"name":"Лосиноостровский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":46,"name":"Марфино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":47,"name":"Марьина роща","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":48,"name":"Останкинский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":49,"name":"Отрадное","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":50,"name":"Ростокино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":51,"name":"Свиблово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":53,"name":"Северное Медведково","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":52,"name":"Северный","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":54,"name":"Южное Медведково","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":55,"name":"Ярославский","type":"Raion","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":"ne","name":None}},
            {"id":7,"name":"ВАО","type":"Okrug","childs":[{"id":56,"name":"Богородское","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":57,"name":"Вешняки","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":59,"name":"Восточное Измайлово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":58,"name":"Восточный","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":60,"name":"Гольяново","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":61,"name":"Ивановское","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":62,"name":"Измайлово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":63,"name":"Косино-Ухтомский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":64,"name":"Метрогородок","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":65,"name":"Новогиреево","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":66,"name":"Новокосино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":67,"name":"Перово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":68,"name":"Преображенское","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":69,"name":"Северное Измайлово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":70,"name":"Соколиная гора","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":71,"name":"Сокольники","type":"Raion","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":"e","name":None}},
            {"id":8,"name":"ЮВАО","type":"Okrug","childs":[{"id":72,"name":"Выхино-Жулебино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":73,"name":"Капотня","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":74,"name":"Кузьминки","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":75,"name":"Лефортово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":76,"name":"Люблино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":77,"name":"Марьино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":78,"name":"Некрасовка","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":79,"name":"Нижегородский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":80,"name":"Печатники","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":81,"name":"Рязанский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":82,"name":"Текстильщики","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":83,"name":"Южнопортовый","type":"Raion","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":"se","name":None}},
            {"id":9,"name":"ЮАО","type":"Okrug","childs":[{"id":84,"name":"Бирюлево Восточное","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":85,"name":"Бирюлево Западное","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":86,"name":"Братеево","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":87,"name":"Даниловский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":88,"name":"Донской","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":89,"name":"Зябликово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":90,"name":"Москворечье-Сабурово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":91,"name":"Нагатино-Садовники","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":92,"name":"Нагатинский затон","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":93,"name":"Нагорный","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":94,"name":"Орехово-Борисово Северное","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":95,"name":"Орехово-Борисово Южное","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":96,"name":"Царицыно","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":97,"name":"Чертаново Северное","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":98,"name":"Чертаново Центральное","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":99,"name":"Чертаново Южное","type":"Raion","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":"s","name":None}},
            {"id":10,"name":"ЮЗАО","type":"Okrug","childs":[{"id":100,"name":"Академический","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":101,"name":"Гагаринский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":102,"name":"Зюзино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":103,"name":"Коньково","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":104,"name":"Котловка","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":105,"name":"Ломоносовский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":106,"name":"Обручевский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":107,"name":"Северное Бутово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":108,"name":"Теплый Стан","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":109,"name":"Черемушки","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":110,"name":"Южное Бутово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":111,"name":"Ясенево","type":"Raion","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":"sw","name":None}},
            {"id":11,"name":"ЗАО","type":"Okrug","childs":[{"id":112,"name":"Внуково","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":113,"name":"Дорогомилово","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":114,"name":"Крылатское","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":115,"name":"Кунцево","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":116,"name":"Можайский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":117,"name":"Ново-Переделкино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":118,"name":"Очаково-Матвеевское","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":119,"name":"Проспект Вернадского","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":120,"name":"Раменки","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":121,"name":"Солнцево","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":122,"name":"Тропарево-Никулино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":123,"name":"Филевский парк","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":124,"name":"Фили-Давыдково","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":349,"name":"Конезавод","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":348,"name":"Рублёво-Архангельское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":350,"name":"Сколково","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":"w","name":None}},
            {"id":1,"name":"СЗАО","type":"Okrug","childs":[{"id":125,"name":"Куркино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":126,"name":"Митино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":127,"name":"Покровское-Стрешнево","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":128,"name":"Северное Тушино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":129,"name":"Строгино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":130,"name":"Хорошево-Мневники","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":131,"name":"Щукино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":132,"name":"Южное Тушино","type":"Raion","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":"nw","name":None}},
            {"id":151,"name":"ЗелАО","type":"Okrug","childs":[{"id":154,"name":"Крюково","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":355,"name":"Матушкино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":152,"name":"Матушкино-Савёлки","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":153,"name":"Панфиловский","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":356,"name":"Савёлки","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":357,"name":"Силино","type":"Raion","childs":[],"direction":{"code":None,"name":None}},{"id":358,"name":"Старое Крюково","type":"Raion","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":None,"name":"Зеленоград"}},
            {"id":325,"name":"НАО (Новомосковский)","type":"Okrug","childs":[{"id":328,"name":"Внуковское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":327,"name":"Воскресенское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":329,"name":"Десёновское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":330,"name":"Кокошкино","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":331,"name":"Марушкинское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":332,"name":"Московский","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":333,"name":"Мосрентген","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":334,"name":"Рязановское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":335,"name":"Сосенское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":336,"name":"Филимонковское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":337,"name":"Щербинка","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":None,"name":"Новая Москва"}},
            {"id":4334,"name":"Новая Москва","type":"Raion","childs":[],"direction":{"code":None,"name":None}},
            {"id":326,"name":"ТАО (Троицкий)","type":"Okrug","childs":[{"id":338,"name":"Вороновское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":339,"name":"Киевский","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":340,"name":"Клёновское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":341,"name":"Краснопахорское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":342,"name":"Михайлово-Ярцевское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":343,"name":"Новофёдоровское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":344,"name":"Первомайское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":345,"name":"Роговское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":346,"name":"Троицк","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}},{"id":347,"name":"Щаповское","type":"Poselenie","childs":[],"direction":{"code":None,"name":None}}],"direction":{"code":None,"name":"Новая Москва"}}
        ]
        
        # Парсим данные и создаем маппинг
        districts_count = 0
        for okrug in cian_districts_data:
            if 'childs' in okrug:
                for district in okrug['childs']:
                    district_name = district.get('name', '').strip()
                    district_id = district.get('id')
                    
                    if district_name and district_id:
                        # Нормализуем название
                        normalized_name = district_name.lower()
                        self.moscow_districts[normalized_name] = district_id
                        
                        # Добавляем нормализованные версии
                        self.add_normalized_variants(normalized_name, district_id)
                        
                        districts_count += 1
        
        logger.info(f"✅ Загружено {districts_count} районов из статичных данных")
        logger.info(f"📊 Всего вариантов названий: {len(self.moscow_districts)}")
        
        # Показываем примеры
        logger.info("📋 Примеры загруженных районов:")
        for i, (name, district_id) in enumerate(list(self.moscow_districts.items())[:10]):
            logger.info(f"   {i+1}. {name} → {district_id}")
    
    def add_normalized_variants(self, normalized_name: str, district_id: int) -> None:
        """Добавляет нормализованные варианты названий районов"""
        
        # Версия без окончаний
        district_normalized = re.sub(r'(?:ский|ський|цкий|кий)$', '', normalized_name)
        if district_normalized != normalized_name:
            self.moscow_districts[district_normalized] = district_id
        
        # Специальные случаи и альтернативные написания
        special_variants = {
            'черемушки': ['черёмушки'],
            'филевский парк': ['филёвский парк'],
            'западное дегунино': ['дегунино'],
            'восточное дегунино': ['дегунино'],
            'ново-переделкино': ['переделкино'],
            'соколиная гора': ['соколиная'],
            'марьина роща': ['марьина'],
            'выхино-жулебино': ['выхино', 'жулебино'],
            'орехово-борисово северное': ['орехово-борисово'],
            'орехово-борисово южное': ['орехово-борисово'],
            'чертаново северное': ['чертаново'],
            'чертаново центральное': ['чертаново'],
            'чертаново южное': ['чертаново'],
            'бирюлево восточное': ['бирюлево'],
            'бирюлево западное': ['бирюлево'],
            'москворечье-сабурово': ['москворечье', 'сабурово'],
            'нагатино-садовники': ['нагатино', 'садовники'],
            'очаково-матвеевское': ['очаково', 'матвеевское'],
            'тропарево-никулино': ['тропарево', 'никулино'],
            'фили-давыдково': ['фили', 'давыдково'],
            'хорошево-мневники': ['хорошево', 'мневники'],
            'покровское-стрешнево': ['покровское', 'стрешнево'],
            'косино-ухтомский': ['косино', 'ухтомский'],
            'проспект вернадского': ['вернадского'],
            'северное тушино': ['тушино'],
            'южное тушино': ['тушино'],
            'северное медведково': ['медведково'],
            'южное медведково': ['медведково'],
            'северное бутово': ['бутово'],
            'южное бутово': ['бутово'],
            'северное измайлово': ['измайлово'],
            'восточное измайлово': ['измайлово'],
            'матушкино-савёлки': ['матушкино', 'савёлки'],
            'старое крюково': ['крюково'],
        }
        
        if normalized_name in special_variants:
            for variant in special_variants[normalized_name]:
                self.moscow_districts[variant] = district_id
    
    def find_district_id_static(self, district: str) -> Optional[int]:
        """Поиск ID района через статичный маппинг с улучшенной логикой"""
        if not district:
            return None
        
        search_district = district.lower().strip()
        
        # 1. Прямой поиск (точное совпадение)
        if search_district in self.moscow_districts:
            district_id = self.moscow_districts[search_district]
            logger.info(f"✅ Найден район (точное совпадение): '{district}' → {district_id}")
            return district_id
        
        # 2. Поиск по частичному совпадению
        for district_name, district_id in self.moscow_districts.items():
            if search_district in district_name or district_name in search_district:
                logger.info(f"✅ Найден район (частичное совпадение): '{district}' ~ '{district_name}' → {district_id}")
                return district_id
        
        # 3. Поиск без окончаний
        search_clean = re.sub(r'(?:ский|ський|цкий|кий)$', '', search_district)
        if search_clean != search_district:
            for district_name, district_id in self.moscow_districts.items():
                district_clean = re.sub(r'(?:ский|ський|цкий|кий)$', '', district_name)
                if search_clean == district_clean:
                    logger.info(f"✅ Найден район (без окончаний): '{district}' → '{district_name}' → {district_id}")
                    return district_id
        
        # 4. Поиск по первому слову (для составных названий)
        if ' ' in search_district:
            first_word = search_district.split()[0]
            for district_name, district_id in self.moscow_districts.items():
                if first_word in district_name:
                    logger.info(f"✅ Найден район (первое слово): '{district}' → '{district_name}' → {district_id}")
                    return district_id
        
        logger.warning(f"❌ ID района '{district}' не найден в статичных данных")
        return None
    
    def extract_district_and_city(self, address: str) -> Tuple[str, str]:
        """Извлекает район и город из адреса"""
        address_lower = address.lower()
        
        # Определяем город
        city = ""
        if "москва" in address_lower:
            city = "москва"
        elif "зеленоград" in address_lower:
            city = "москва"  # Зеленоград - это Москва
        elif "московская область" in address_lower or "м.о." in address_lower:
            # Ищем конкретный город МО
            for city_name in self.mo_cities.keys():
                if city_name in address_lower:
                    city = city_name
                    break
            if not city:
                city = "московская_область"
        
        # Определяем район/муниципальный округ
        district = ""
        
        # Для Москвы ищем муниципальный округ
        if city == "москва":
            patterns = [
                r'муниципальный округ\s+([^,]+)',
                r'вн\.тер\.г\.\s*муниципальный округ\s+([^,]+)',
                r'округ\s+([^,]+)',
                r'район\s+([^,]+)',
                r'([^,\s]+)\s+район',
            ]
            
            for pattern in patterns:
                match = re.search(pattern, address_lower)
                if match:
                    district = match.group(1).strip()
                    # Убираем лишние слова
                    district = re.sub(r'\s+дом\s+.*', '', district)
                    district = re.sub(r'\s+ул\s+.*', '', district)
                    district = re.sub(r'\s+пер\s+.*', '', district)
                    district = re.sub(r'\s+б-р\s+.*', '', district)
                    district = re.sub(r'\s+пр-кт\s+.*', '', district)
                    district = re.sub(r'\s+г\s+.*', '', district)
                    district = district.strip()
                    break
        
        # Для МО ищем микрорайон или район
        elif city in self.mo_cities:
            patterns = [
                r'мкр\s+([^,]+)',
                r'микрорайон\s+([^,]+)',
                r'район\s+([^,]+)',
                r'([^,\s]+)\s+район',
            ]
            
            for pattern in patterns:
                match = re.search(pattern, address_lower)
                if match:
                    district = match.group(1).strip()
                    break
        
        return district, city
    
    def create_search_strategy(self, district: str, city: str) -> Tuple[str, Optional[int], Optional[str], str, str]:
        """Создает стратегию поиска и URL"""
        district_clean = district.lower().strip()
        city_clean = city.lower().strip()
        
        # Стратегия 1: Поиск по ID района Москвы через статичный маппинг
        if city_clean == "москва" and district_clean:
            district_id = self.find_district_id_static(district_clean)
            if district_id:
                strategy = "district_id_static"
                url = f"https://www.cian.ru/cat.php?deal_type=sale&engine_version=2&offer_type=offices&district%5B0%5D={district_id}"
                explanation = f"Поиск по ID района {district_clean} = {district_id} (статичный маппинг)"
                return strategy, district_id, None, url, explanation
        
        # Стратегия 2: Поиск через поддомен МО
        if city_clean in self.mo_cities:
            city_data = self.mo_cities[city_clean]
            subdomain = city_data['subdomain']
            strategy = "subdomain"
            url = f"https://{subdomain}.cian.ru/cat.php?deal_type=sale&engine_version=2&offer_type=offices"
            explanation = f"Поиск через поддомен {subdomain}.cian.ru"
            return strategy, None, subdomain, url, explanation
        
        # Стратегия 3: Поиск по всей Москве
        if city_clean == "москва":
            strategy = "region_moscow"
            url = "https://www.cian.ru/cat.php?deal_type=sale&engine_version=2&offer_type=offices&region=1"
            explanation = "Поиск по всей Москве (region=1)"
            return strategy, None, None, url, explanation
        
        # Стратегия 4: Поиск по всей МО
        if city_clean == "московская_область" or any(city_clean.startswith(mo_city) for mo_city in self.mo_cities.keys()):
            strategy = "region_mo"
            url = "https://www.cian.ru/cat.php?deal_type=sale&engine_version=2&offer_type=offices&region=4593"
            explanation = "Поиск по всей МО (region=4593)"
            return strategy, None, None, url, explanation
        
        # Fallback: общий поиск
        strategy = "fallback"
        url = "https://www.cian.ru/cat.php?deal_type=sale&engine_version=2&offer_type=offices"
        explanation = "Общий поиск (fallback)"
        return strategy, None, None, url, explanation
    
    def test_address(self, address: str) -> DistrictTestResult:
        """Тестирует один адрес"""
        logger.info(f"\n📍 Тестирование: {address}")
        
        # Извлекаем район и город
        district, city = self.extract_district_and_city(address)
        
        logger.info(f"   Извлечено: район='{district}', город='{city}'")
        
        # Создаем стратегию поиска
        strategy, district_id, subdomain, url, explanation = self.create_search_strategy(district, city)
        
        logger.info(f"   Стратегия: {strategy}")
        if district_id:
            logger.info(f"   ID района: {district_id}")
        if subdomain:
            logger.info(f"   Поддомен: {subdomain}.cian.ru")
        logger.info(f"   Объяснение: {explanation}")
        logger.info(f"   URL: {url}")
        
        # Определяем успешность
        success = True
        if city == "москва" and district and strategy != "district_id_static":
            success = False
            logger.warning(f"   ⚠️ Район '{district}' не найден в статичных данных")
        elif city in self.mo_cities and strategy != "subdomain":
            success = False
            logger.warning(f"   ⚠️ Для города '{city}' не найден поддомен")
        
        status = "✅ ПРОЙДЕН" if success else "❌ ТРЕБУЕТ ВНИМАНИЯ"
        logger.info(f"   Статус: {status}")
        
        return DistrictTestResult(
            address=address,
            extracted_district=district,
            extracted_city=city,
            strategy=strategy,
            district_id=district_id,
            subdomain=subdomain,
            search_url=url,
            explanation=explanation,
            success=success
        )
    
    def run_all_tests(self) -> List[DistrictTestResult]:
        """Выполняет все тесты"""
        logger.info("🚀 ЗАПУСК ТЕСТОВ ЛОГИКИ ОПРЕДЕЛЕНИЯ РАЙОНОВ (СТАТИЧНЫЙ МАППИНГ)")
        logger.info("=" * 80)
        
        results = []
        
        for i, address in enumerate(self.test_addresses, 1):
            logger.info(f"\n{'='*60}")
            logger.info(f"🧪 ТЕСТ {i}/{len(self.test_addresses)}")
            logger.info(f"{'='*60}")
            
            result = self.test_address(address)
            results.append(result)
        
        # Итоговая статистика
        successful_count = sum(1 for r in results if r.success)
        total_count = len(results)
        
        logger.info(f"\n{'='*80}")
        logger.info(f"📊 ИТОГОВАЯ СТАТИСТИКА")
        logger.info(f"{'='*80}")
        logger.info(f"✅ Успешно обработано: {successful_count}/{total_count}")
        logger.info(f"❌ Требуют внимания: {total_count - successful_count}/{total_count}")
        logger.info(f"📈 Процент успеха: {successful_count/total_count*100:.1f}%")
        
        # Группировка по стратегиям
        strategies = {}
        for result in results:
            if result.strategy not in strategies:
                strategies[result.strategy] = []
            strategies[result.strategy].append(result)
        
        logger.info(f"\n📋 СТАТИСТИКА ПО СТРАТЕГИЯМ:")
        for strategy, strategy_results in strategies.items():
            successful = sum(1 for r in strategy_results if r.success)
            total = len(strategy_results)
            logger.info(f"   {strategy}: {successful}/{total} ({successful/total*100:.1f}%)")
        
        # Список проблемных адресов
        problematic = [r for r in results if not r.success]
        if problematic:
            logger.warning(f"\n⚠️ ПРОБЛЕМНЫЕ АДРЕСА:")
            for i, result in enumerate(problematic, 1):
                logger.warning(f"   {i}. {result.address}")
                logger.warning(f"      Район: '{result.extracted_district}', Город: '{result.extracted_city}'")
                logger.warning(f"      Стратегия: {result.strategy}")
        
        return results
    
    def export_results_to_file(self, results: List[DistrictTestResult], filename: str = "district_test_results_static.txt"):
        """Экспортирует результаты в файл"""
        with open(filename, 'w', encoding='utf-8') as f:
            f.write("⚡ ОТЧЕТ ТЕСТИРОВАНИЯ ЛОГИКИ ПОИСКА ПО РАЙОНАМ (СТАТИЧНЫЙ МАППИНГ)\n")
            f.write("=" * 80 + "\n")
            
            successful_count = sum(1 for r in results if r.success)
            total_count = len(results)
            
            f.write(f"📊 Общие результаты:\n")
            f.write(f"   • Всего тестов: {total_count}\n")
            f.write(f"   • Пройдено: {successful_count}\n")
            f.write(f"   • Провалено: {total_count - successful_count}\n")
            f.write(f"   • Успешность: {successful_count/total_count*100:.1f}%\n")
            f.write(f"   • Режим: СТАТИЧНЫЙ МАППИНГ\n")
            f.write(f"   • Районов загружено: {len(self.moscow_districts)}\n\n")
            
            f.write("📋 ДЕТАЛИ ТЕСТОВ:\n")
            f.write("-" * 80 + "\n")
            
            for i, result in enumerate(results, 1):
                status = "✅ ПРОЙДЕН" if result.success else "❌ ТРЕБУЕТ ВНИМАНИЯ"
                f.write(f"{i}. {result.extracted_city.title()} - {result.extracted_district.title()}: {status}\n")
                f.write(f"   Адрес: {result.address}\n")
                f.write(f"   Извлечено: район='{result.extracted_district}', город='{result.extracted_city}'\n")
                f.write(f"   Стратегия: {result.strategy}\n")
                if result.district_id:
                    f.write(f"   ID района: {result.district_id}\n")
                if result.subdomain:
                    f.write(f"   Поддомен: {result.subdomain}.cian.ru\n")
                f.write(f"   Объяснение: {result.explanation}\n")
                f.write(f"   URL: {result.search_url}\n")
                f.write("\n")
        
        logger.info(f"📄 Результаты экспортированы в файл: {filename}")
        
        # Дополнительно экспортируем маппинг районов
        mapping_filename = "moscow_districts_static_mapping.txt"
        with open(mapping_filename, 'w', encoding='utf-8') as f:
            f.write("📋 МАППИНГ РАЙОНОВ МОСКВЫ (СТАТИЧНЫЙ)\n")
            f.write("=" * 50 + "\n")
            f.write(f"Всего районов: {len(self.moscow_districts)}\n\n")
            
            for district_name, district_id in sorted(self.moscow_districts.items()):
                f.write(f"{district_name} → {district_id}\n")
        
        logger.info(f"📄 Маппинг районов экспортирован в файл: {mapping_filename}")

def main():
    """Основная функция"""
    tester = DistrictSearchTesterAPI()
    results = tester.run_all_tests()
    
    # Экспортируем результаты
    tester.export_results_to_file(results)
    
    return results

if __name__ == "__main__":
    main()