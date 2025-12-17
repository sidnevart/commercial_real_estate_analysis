import argparse
import logging
from parser.offers_cache import offers_cache

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def show_cache_stats():
    stats = offers_cache.get_cache_stats()
    
    print("📊 СТАТИСТИКА КЕША ОБЪЯВЛЕНИЙ:")
    print("=" * 50)
    print(f"Всего объявлений: {stats['total_offers']}")
    print(f"Всего поисков: {stats['total_searches']}")
    print(f"Валидных объявлений: {stats['valid_offers']}")
    print(f"Валидных поисков: {stats['valid_searches']}")
    print(f"Коэффициент попаданий: {stats['hit_rate']:.1f}%")
    print("=" * 50)

def cleanup_cache():
    deleted = offers_cache.cleanup_expired()
    print(f"🗑️ Очищено {deleted} просроченных записей")

def clear_cache():
    offers_cache.clear_cache()
    print("🗑️ Кеш полностью очищен")

def main():
    parser = argparse.ArgumentParser(description='Управление кешем объявлений')
    parser.add_argument('--stats', action='store_true', help='Показать статистику')
    parser.add_argument('--cleanup', action='store_true', help='Очистить просроченные записи')
    parser.add_argument('--clear', action='store_true', help='Полная очистка кеша')
    
    args = parser.parse_args()
    
    if args.stats:
        show_cache_stats()
    elif args.cleanup:
        cleanup_cache()
    elif args.clear:
        clear_cache()
    else:
        parser.print_help()


def show_distances_in_cache():
    from parser.offers_cache import offers_cache
    import sqlite3
    
    try:
        with sqlite3.connect(offers_cache.db_path) as conn:
            cursor = conn.execute("""
                SELECT 
                    JSON_EXTRACT(offer_data, '$.id') as offer_id,
                    JSON_EXTRACT(offer_data, '$.address') as address,
                    distance_to_lot,
                    JSON_EXTRACT(offer_data, '$.distance_to_lot') as json_distance
                FROM cached_offers 
                ORDER BY id DESC 
                LIMIT 10
            """)
            
            results = cursor.fetchall()
            
            print("📊 ПОСЛЕДНИЕ 10 ОБЪЯВЛЕНИЙ В КЕШЕ:")
            print("=" * 80)
            for row in results:
                offer_id, address, col_distance, json_distance = row
                address_short = address[:50] + "..." if len(address) > 50 else address
                print(f"ID: {offer_id}")
                print(f"   Адрес: {address_short}")
                print(f"   Колонка distance_to_lot: {col_distance}")
                print(f"   JSON distance_to_lot: {json_distance}")
                print("-" * 80)
                
    except Exception as e:
        print(f"❌ Ошибка диагностики кеша: {e}")

if __name__ == "__main__":
    show_distances_in_cache()
