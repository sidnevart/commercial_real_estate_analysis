# test_publication_date.py
import asyncio
from parser.torgi_async import _fetch_json

async def get_publication_date(lot_id: str):
    # URL для получения деталей лота
    url = f"https://torgi.gov.ru/new/api/public/lotcards/{lot_id}"
    data = await _fetch_json(url)
    # Обычно дата публикации — это поле firstVersionPublicationDate
    pub_date = data.get("firstVersionPublicationDate")
    print(f"Лот {lot_id}: дата публикации = {pub_date}")
    return pub_date

async def main():
    # Пример ID лота (замени на реальный)
    test_lot_id = "21000005000000025961_1"
    await get_publication_date(test_lot_id)

if __name__ == "__main__":
    asyncio.run(main())
