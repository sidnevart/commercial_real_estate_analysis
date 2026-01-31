from __future__ import annotations
import logging
from datetime import datetime  # ДОБАВЛЕНО: импорт datetime
from typing import Any, List, Dict, Optional
from googleapiclient.discovery import build
from google.oauth2 import service_account
from core.models import Lot, Offer
from core.config import CONFIG
from .config import GSHEET_ID, GSHEET_CREDS_PATH
from parser.gpt_classifier import get_size_category
# В начале файла parser/google_sheets.py добавляем:
from uuid import UUID

logger = logging.getLogger(__name__)

SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]

_creds = service_account.Credentials.from_service_account_file(GSHEET_CREDS_PATH, scopes=SCOPES)
_svc = build("sheets", "v4", credentials=_creds)


def check_if_basement_lot(lot_description: str) -> bool:
    if not lot_description:
        return False
    
    description_lower = lot_description.lower()
    basement_keywords = [
        'подвал', 'полуподвал', 'цокольный этаж', 'цоколь',
        'подвальное помещение', 'полуподвальное помещение',
        'цокольное помещение', 'подземный этаж', 'минус 1 этаж',
        '-1 этаж', 'этаж -1', 'подземный уровень'
    ]
    
    return any(keyword in description_lower for keyword in basement_keywords)


def check_if_top_floor(description: str) -> bool:
    if not description:
        return False
    desc = description.lower()
    keywords = [
        "верхний этаж", "последний этаж", "мансарда", "пентхаус",
        "top floor", "last floor", "attic", "roof", "чердак", "эксплуатируемая кровля"
    ]
    return any(k in desc for k in keywords)

def _append(range_: str, values: List[List]):
    if not values:
        logger.warning(f"Пытаемся добавить пустой список в {range_}")
        return
    
    try:
        logger.info(f"Добавление {len(values)} строк в диапазон {range_}")
        
        sheet_name = range_.split('!')[0] 
        
        try:
            sheets_metadata = _svc.spreadsheets().get(spreadsheetId=GSHEET_ID).execute()
            sheet_exists = any(sheet['properties']['title'] == sheet_name for sheet in sheets_metadata['sheets'])
            
            if not sheet_exists:
                logger.info(f"Лист '{sheet_name}' не существует, создаем новый")
                body = {
                    'requests': [{
                        'addSheet': {
                            'properties': {
                                'title': sheet_name,
                                'gridProperties': {
                                    'frozenRowCount': 1
                                }
                            }
                        }
                    }]
                }
                _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
                logger.info(f"✅ Лист '{sheet_name}' успешно создан")
                
        except Exception as e:
            logger.warning(f"Ошибка при проверке/создании листа: {e}")
        
        response = _svc.spreadsheets().values().append(
            spreadsheetId=GSHEET_ID,
            range=range_,
            valueInputOption="USER_ENTERED",
            body={"values": values}
        ).execute()
        
        logger.info(f"Результат добавления: {response.get('updates', {}).get('updatedCells', 0)} ячеек обновлено")
        return response
        
    except Exception as e:
        logger.error(f"Ошибка при добавлении данных в {range_}: {e}", exc_info=True)
        raise


def _get_offers_from_sheet(sheet_name: str, lot_uuid: str, radius_km: float, offer_type: str) -> List[Offer]:
    try:
        logger.info(f"🔍 Ищем аналоги в таблице {sheet_name} для лота {lot_uuid}")
        
        result = _svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range=f"{sheet_name}!A:J"
        ).execute()
        
        values = result.get('values', [])
        if len(values) <= 1:
            logger.info(f"Таблица {sheet_name} пуста или содержит только заголовки")
            return []
        
        offers = []
        headers = values[0] if values else []
        logger.info(f"Заголовки в {sheet_name}: {headers}")
        
        uuid_idx = 8          
        address_idx = 1       
        district_idx = 2      
        area_idx = 3          
        price_per_sqm_idx = 4 
        total_price_idx = 5    
        distance_idx = 6      
        url_idx = 7           
        offer_id_idx = 9      
        
        matching_rows = 0
        for i, row in enumerate(values[1:], 1):
            try:
                if len(row) <= uuid_idx:
                    continue
                    
                row_uuid = str(row[uuid_idx]).strip()
                target_uuid = str(lot_uuid).strip()
                
                if row_uuid != target_uuid:
                    continue
                
                matching_rows += 1
                logger.info(f"Найдена подходящая строка {i} для UUID {lot_uuid}")
                
                area = _safe_parse_float(row[area_idx] if len(row) > area_idx else '0')
                if area <= 0:
                    logger.debug(f"Пропускаем строку {i}: площадь = {area}")
                    continue
                
                total_price = _safe_parse_float(row[total_price_idx] if len(row) > total_price_idx else '0')
                if total_price <= 0:
                    logger.warning(f"Пропускаем объявление {i} без цены")
                    continue
                
                distance = _safe_parse_float(row[distance_idx] if len(row) > distance_idx else '0')
                if radius_km > 0 and distance > radius_km:
                    logger.debug(f"Пропускаем объявление {i}: расстояние {distance} > {radius_km}")
                    continue
                
                offer = Offer(
                    id=row[offer_id_idx] if len(row) > offer_id_idx else f"sheet_{i}",
                    title=f"Аналог {offer_type}",
                    address=row[address_idx] if len(row) > address_idx else "",
                    area=area,
                    price=total_price,
                    url=row[url_idx] if len(row) > url_idx else "",
                    type=offer_type,
                    lot_uuid=lot_uuid 
                )
                
                offer.distance_to_lot = distance
                offer.price_per_sqm = _safe_parse_float(row[price_per_sqm_idx] if len(row) > price_per_sqm_idx else '0')
                if len(row) > district_idx:
                    offer.district = row[district_idx]
                
                offers.append(offer)
                
                logger.info(f"✅ Добавлено объявление {i}: {offer.address[:50]}, "
                           f"{offer.area} м², {offer.price:,.0f} ₽, "
                           f"{offer.price_per_sqm:,.0f} ₽/м², {distance:.1f} км")
                
            except Exception as e:
                logger.warning(f"Ошибка обработки строки {i} в {sheet_name}: {e}")
                continue
        
        logger.info(f"📊 Из {sheet_name} найдено {matching_rows} строк с UUID {lot_uuid}, загружено {len(offers)} валидных объявлений")
        return offers
        
    except Exception as e:
        logger.error(f"Ошибка чтения таблицы {sheet_name}: {e}")
        import traceback
        logger.error(f"Трейсбек: {traceback.format_exc()}")
        return []

def find_analogs_in_sheets_optimized(lot_uuid: str, radius_km: float = 3.0) -> List[Offer]:
    logger.info(f"🔍 Поиск аналогов для лота {lot_uuid} в радиусе {radius_km} км")
    
    try:
        analogs = []
        
        sale_offers = _get_offers_from_sheet("cian_sale_all", lot_uuid, radius_km, "sale")
        analogs.extend(sale_offers)
        
        rent_offers = _get_offers_from_sheet("cian_rent_all", lot_uuid, radius_km, "rent")
        analogs.extend(rent_offers)
        
        logger.info(f"✅ Найдено {len(analogs)} аналогов ({len(sale_offers)} продажа, {len(rent_offers)} аренда)")
        return analogs
        
    except Exception as e:
        logger.error(f"❌ Ошибка поиска аналогов в таблицах: {e}")
        return []


def _get_offers_by_address_from_sheet(sheet_name: str, address: str, radius_km: float, offer_type: str) -> List[Offer]:
    """
    Поиск аналогов в таблице по адресу.
    Сначала пробует Google Sheets API, потом fallback на локальный CSV.
    """
    import os
    from pathlib import Path
    
    # Fallback на локальный CSV файл
    csv_path = Path(__file__).parent.parent / f"{sheet_name}.csv"
    
    if csv_path.exists():
        return _get_offers_from_local_csv(csv_path, address, radius_km, offer_type)
    
    # Пробуем Google Sheets API
    try:
        return _get_offers_by_address_from_google_sheet(sheet_name, address, radius_km, offer_type)
    except Exception as e:
        logger.warning(f"Google Sheets API failed: {e}, trying local CSV")
        return []


def _get_offers_from_local_csv(csv_path, address: str, radius_km: float, offer_type: str) -> List[Offer]:
    """Загрузка аналогов из локального CSV файла"""
    import csv
    
    logger.info(f"📂 Загружаем аналоги из локального CSV: {csv_path}")
    logger.info(f"   Ищем по адресу: '{address}', радиус: {radius_km} км")
    
    offers = []
    address_lower = address.lower()
    
    # Извлекаем город из адреса (ищем "Москва", "Санкт-Петербург" и т.д.)
    city_keywords = ['москва', 'санкт-петербург', 'петербург', 'спб']
    target_city = None
    for city in city_keywords:
        if city in address_lower:
            target_city = city
            break
    
    if not target_city:
        # Пробуем первое значимое слово
        for part in address_lower.split(','):
            part = part.strip()
            if len(part) > 3 and part not in ['россия', 'рф', 'russia']:
                target_city = part
                break
    
    logger.info(f"   Целевой город: '{target_city}'")
    
    matched_count = 0
    skipped_city = 0
    skipped_distance = 0
    
    try:
        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            
            for i, row in enumerate(reader):
                try:
                    row_address = row.get('Адрес', '')
                    row_address_lower = row_address.lower()
                    
                    # Проверяем совпадение города
                    if target_city and target_city not in row_address_lower:
                        skipped_city += 1
                        continue
                    
                    # Парсим данные
                    area_str = row.get('Площадь, м²', '0').replace('м²', '').replace(',', '.').strip()
                    area = float(''.join(c for c in area_str if c.isdigit() or c == '.') or '0')
                    
                    price_str = row.get('Общая стоимость, ₽', '0').replace('₽', '').replace(' ', '').replace(',', '.').strip()
                    price = float(''.join(c for c in price_str if c.isdigit() or c == '.') or '0')
                    
                    if area <= 0 or price <= 0:
                        continue
                    
                    # Фильтруем по расстоянию
                    distance = 0.0
                    dist_str = row.get('Расстояние, км', '0')
                    if dist_str:
                        try:
                            distance = float(dist_str.replace('км', '').replace(',', '.').strip() or '0')
                        except:
                            distance = 0.0
                    
                    if radius_km > 0 and distance > radius_km:
                        skipped_distance += 1
                        continue
                    
                    matched_count += 1
                    
                    offer = Offer(
                        id=row.get('ID объявления', f"csv_{i}"),
                        title=f"Аналог {offer_type}",
                        address=row_address,
                        area=area,
                        price=price,
                        url=row.get('Ссылка', ''),
                        type=offer_type,
                        lot_uuid=row.get('UUID лота', ''),  # Берём из CSV или пустая строка
                    )
                    
                    offer.distance_to_lot = distance
                    
                    price_per_sqm_str = row.get('Цена за м²', '0').replace('₽', '').replace(' ', '').replace(',', '.').strip()
                    offer.price_per_sqm = float(''.join(c for c in price_per_sqm_str if c.isdigit() or c == '.') or '0')
                    
                    offer.district = row.get('Район', '')
                    
                    offers.append(offer)
                    
                except Exception as e:
                    logger.debug(f"Ошибка парсинга строки {i}: {e}")
                    continue
        
        logger.info(f"✅ Загружено {len(offers)} аналогов из CSV "
                   f"(matched: {matched_count}, skipped_city: {skipped_city}, skipped_dist: {skipped_distance})")
        return offers
        
    except Exception as e:
        logger.error(f"❌ Ошибка чтения CSV: {e}")
        return []


def _get_offers_by_address_from_google_sheet(sheet_name: str, address: str, radius_km: float, offer_type: str) -> List[Offer]:
    """Поиск аналогов в Google Sheets по адресу"""
    try:
        result = _svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range=f"{sheet_name}!A:J"
        ).execute()
        
        values = result.get('values', [])
        if not values:
            return []
        
        offers = []
        headers = values[0] if values else []
        
        # Индексы колонок
        try:
            address_idx = headers.index('Адрес') if 'Адрес' in headers else 1
            area_idx = headers.index('Площадь, м²') if 'Площадь, м²' in headers else 3
            price_idx = headers.index('Общая стоимость, ₽') if 'Общая стоимость, ₽' in headers else 5
            url_idx = headers.index('Ссылка') if 'Ссылка' in headers else 7
            id_idx = headers.index('ID объявления') if 'ID объявления' in headers else 9
            district_idx = headers.index('Район') if 'Район' in headers else 2
        except:
            address_idx, area_idx, price_idx, url_idx, id_idx, district_idx = 1, 3, 5, 7, 9, 2
        
        address_lower = address.lower()
        address_parts = address_lower.split(',')
        
        for i, row in enumerate(values[1:], start=1):
            try:
                if len(row) < max(address_idx, area_idx, price_idx) + 1:
                    continue
                
                row_address = row[address_idx] if len(row) > address_idx else ''
                row_address_lower = row_address.lower()
                
                # Проверяем совпадение
                match = False
                for part in address_parts[:2]:
                    part = part.strip()
                    if len(part) > 3 and part in row_address_lower:
                        match = True
                        break
                
                if not match:
                    continue
                
                area = _safe_parse_float(row[area_idx] if len(row) > area_idx else '0')
                price = _safe_parse_float(row[price_idx] if len(row) > price_idx else '0')
                
                if area <= 0 or price <= 0:
                    continue
                
                offer = Offer(
                    id=row[id_idx] if len(row) > id_idx else f"gs_{i}",
                    title=f"Аналог {offer_type}",
                    address=row_address,
                    area=area,
                    price=price,
                    url=row[url_idx] if len(row) > url_idx else '',
                    type=offer_type,
                )
                
                offer.district = row[district_idx] if len(row) > district_idx else ''
                
                offers.append(offer)
                
            except Exception as e:
                continue
        
        return offers
        
    except Exception as e:
        logger.error(f"Google Sheets API error: {e}")
        return []


def find_analogs_by_address_in_sheets(address: str, radius_km: float = 3.0) -> List[Offer]:
    logger.info(f"🔍 Поиск аналогов по адресу '{address}' в радиусе {radius_km} км")
    
    try:
        analogs = []
        
        for sheet_name, offer_type in [("cian_sale_all", "sale"), ("cian_rent_all", "rent")]:
            sheet_offers = _get_offers_by_address_from_sheet(sheet_name, address, radius_km, offer_type)
            analogs.extend(sheet_offers)
        
        logger.info(f"✅ Найдено {len(analogs)} аналогов по адресу")
        return analogs
        
    except Exception as e:
        logger.error(f"❌ Ошибка поиска аналогов по адресу: {e}")
        return []
        


def push_lots(lots: List[Lot], sheet_name: str = "lots_all"):
    logger.info(f"Начинаем выгрузку {len(lots)} лотов в Google Sheets на лист {sheet_name}")
    
    if not lots:
        logger.warning("Список лотов пуст, выгрузка не выполнена")
        return
    
    try:
        try:
            existing_values = _svc.spreadsheets().values().get(
                spreadsheetId=GSHEET_ID,
                range=f"{sheet_name}!A:A"
            ).execute()
            
            existing_data = existing_values.get('values', [])
            next_lot_number = len(existing_data) if len(existing_data) > 1 else 1
            
        except Exception as e:
            logger.warning(f"Не удалось определить текущее количество лотов: {e}")
            next_lot_number = 1
        
        rows = []
        seen_lots = set()
        
        for lot in lots:
            try:
                classification = getattr(lot, 'classification', None)
            except Exception as e:
                logger.error(f"Ошибка получения классификации для лота {lot.id}: {e}")
                
            lot_signature = (lot.address.strip().lower(), round(lot.area, 2))
            if lot_signature in seen_lots:
                logging.info(f"Пропуск дубликата лота: {lot.name} ({lot.address}, {lot.area} м²)")
                continue
            seen_lots.add(lot_signature)
            size_category = get_size_category(lot.area)
            lot_description = f"{lot.name} {lot.address}"
            is_basement = check_if_basement_lot(lot_description)
            is_top_floor = check_if_top_floor(lot_description)
            
            row = [
                next_lot_number,  
                lot.name,         
                lot.address,      
                getattr(lot, 'district', 'Неизвестно'),  
                lot.property_category, 
                lot.area,         
                getattr(lot, 'current_price_per_sqm', 0), 
                getattr(lot, 'market_price_per_sqm', 0),  
                lot.price,        
                getattr(lot, 'market_value', 0), 
                getattr(lot, 'capitalization_rub', 0),  
                getattr(lot, 'capitalization_percent', 0) * 100,  # Конвертируем доли в проценты
                getattr(lot, 'monthly_gap', 0) * 12, 
                getattr(lot, 'annual_yield_percent', 0) * 100,  # Конвертируем доли в проценты
                lot.auction_type,  
                lot.notice_number,  
                lot.auction_url,   
                str(lot.uuid),     
                size_category,
                'Да' if is_basement else 'Нет', 
                'Да' if is_top_floor else 'Нет',  
                getattr(lot, 'sale_offers_count', 0),  
                getattr(lot, 'rent_offers_count', 0), 
                getattr(lot, 'filtered_sale_offers_count', 0), 
                getattr(lot, 'filtered_rent_offers_count', 0),  
                getattr(lot, 'plus_rental', 0),   
                getattr(lot, 'plus_sale', 0),     
                getattr(lot, 'plus_count', 0),    
                getattr(lot, 'status', 'unknown'),  
                getattr(lot, 'daily_lot_number', None),
                getattr(lot, 'lot_date', None),
                getattr(lot, 'category', None),
                getattr(lot, 'property_category', ''),
                getattr(lot, 'capitalization_without_offices', ''),
                getattr(lot, 'capitalization_without_offices_percent', 0) * 100  # Конвертируем доли в проценты



            ]
            rows.append(row)
            next_lot_number += 1
        
        _append(sheet_name, rows)
        logger.info(f"Успешно добавлено {len(rows)} лотов в таблицу {sheet_name}")
        
        try:
            sheets_metadata = _svc.spreadsheets().get(spreadsheetId=GSHEET_ID).execute()
            sheet_id = None
            for sheet in sheets_metadata['sheets']:
                if sheet['properties']['title'] == sheet_name:
                    sheet_id = sheet['properties']['sheetId']
                    break
            
            if sheet_id is not None:
                format_requests = []
                
                start_row = next_lot_number - len(rows)
                end_row = next_lot_number


                format_requests.append({
                    "addConditionalFormatRule": {
                        "rule": {
                            "ranges": [{
                                "sheetId": sheet_id,
                                "startRowIndex": start_row - 1,
                                "endRowIndex": end_row,
                                "startColumnIndex": 33, 
                                "endColumnIndex": 34
                            }],
                            "booleanRule": {
                                "condition": {
                                    "type": "CUSTOM_FORMULA",
                                    "values": [{"userEnteredValue": f"=AND(AI{start_row}>=0.15,AI{start_row}>0)"}]
                                },
                                "format": {
                                    "backgroundColor": {"red": 0.7176, "green": 0.8823, "blue": 0.7176}
                                }
                            }
                        },
                        "index": 2
                    }
                })

                format_requests.append({
                    "addConditionalFormatRule": {
                        "rule": {
                            "ranges": [{
                                "sheetId": sheet_id,
                                "startRowIndex": start_row - 1,
                                "endRowIndex": end_row,
                                "startColumnIndex": 34, 
                                "endColumnIndex": 35
                            }],
                            "booleanRule": {
                                "condition": {
                                    "type": "CUSTOM_FORMULA",
                                    "values": [{"userEnteredValue": f"=AND(AJ{start_row}>=0.15,AJ{start_row}>0)"}]
                                },
                                "format": {
                                    "backgroundColor": {"red": 0.7176, "green": 0.8823, "blue": 0.7176}
                                }
                            }
                        },
                        "index": 3
                    }
                })
                
                format_requests.append({
                    "addConditionalFormatRule": {
                        "rule": {
                            "ranges": [{
                                "sheetId": sheet_id,
                                "startRowIndex": start_row - 1,
                                "endRowIndex": end_row,
                                "startColumnIndex": 13,  
                                "endColumnIndex": 14
                            }],
                            "booleanRule": {
                                "condition": {
                                    "type": "CUSTOM_FORMULA",
                                    "values": [{"userEnteredValue": f"=AND(N{start_row}>=0.2,N{start_row}>0)"}]  # ИСПРАВЛЕНО: правильный номер строки
                                },
                                "format": {
                                    "backgroundColor": {"red": 0.7176, "green": 0.8823, "blue": 0.7176}
                                }
                            }
                        },
                        "index": 0
                    }
                })

                format_requests.append({
                    "addConditionalFormatRule": {
                        "rule": {
                            "ranges": [{
                                "sheetId": sheet_id,
                                "startRowIndex": start_row - 1,
                                "endRowIndex": end_row,
                                "startColumnIndex": 11,  
                                "endColumnIndex": 12
                            }],
                            "booleanRule": {
                                "condition": {
                                    "type": "CUSTOM_FORMULA",
                                    "values": [{"userEnteredValue": f"=AND(L{start_row}>=0.15,L{start_row}>0)"}] 
                                },
                                "format": {
                                    "backgroundColor": {"red": 0.7176, "green": 0.8823, "blue": 0.7176}
                                }
                            }
                        },
                        "index": 1
                    }
                })
                
                
                if format_requests:
                    _svc.spreadsheets().batchUpdate(
                        spreadsheetId=GSHEET_ID,
                        body={"requests": format_requests}
                    ).execute()
                    
                    logger.info("🎨 Применено условное форматирование")
            
        except Exception as e:
            logger.error(f"❌ Ошибка при применении форматирования: {e}")
            
        
    except Exception as e:
        logger.error(f"Ошибка при выгрузке лотов в Google Sheets: {e}")
        raise



def _format_cells(sheet_id, start_row, end_row, column, condition, color):
    """Apply conditional formatting to a range of cells with improved handling."""
    condition_mapping = {
        "NUMBER_LESS_THAN_OR_EQUAL": "NUMBER_LESS_THAN_EQ",
        "NUMBER_GREATER_THAN_OR_EQUAL": "NUMBER_GREATER_THAN_EQ",
        "NUMBER_LESS": "NUMBER_LESS",
        "NUMBER_GREATER": "NUMBER_GREATER",
        "NUMBER_EQUAL": "NUMBER_EQ",
        "NUMBER_EQ": "NUMBER_EQ",
        "NUMBER_GREATER_THAN_EQ": "NUMBER_GREATER_THAN_EQ"
    }
    
    parts = condition.split(' ', 1)
    condition_type = parts[0]
    condition_value = parts[1] if len(parts) > 1 else None
    
    if condition_type in condition_mapping:
        api_condition_type = condition_mapping[condition_type]
    else:
        api_condition_type = condition_type
    
    logger.info(f"Применяем форматирование: {condition_type} -> {api_condition_type} со значением {condition_value}")
    
    rule = {
        "ranges": [{
            "sheetId": sheet_id,
            "startRowIndex": start_row,
            "endRowIndex": end_row,
            "startColumnIndex": column,
            "endColumnIndex": column + 1
        }],
        "booleanRule": {
            "condition": {"type": api_condition_type},
            "format": {"backgroundColor": color}
        }
    }
    
    if condition_value:
        try:
            num_value = float(condition_value)
            
            if num_value.is_integer():
                formatted_value = str(int(num_value))  
            else:
                formatted_value = str(num_value)  
                
            rule["booleanRule"]["condition"]["values"] = [{"userEnteredValue": formatted_value}]
            logger.debug(f"Использовано числовое значение: {formatted_value}")
            
        except ValueError:
            rule["booleanRule"]["condition"]["values"] = [{"userEnteredValue": condition_value}]
            logger.debug(f"Использовано строковое значение: {condition_value}")
    
    request = {"addConditionalFormatRule": {"rule": rule, "index": 0}}
    body = {"requests": [request]}
    
    try:
        _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
        logger.debug(f"Успешно применено форматирование для колонки {column}")
    except Exception as e:
        logger.error(f"Ошибка при применении форматирования для колонки {column}: {e}")
        
        if condition_value and api_condition_type in ["NUMBER_GREATER_THAN_EQ", "NUMBER_EQ"]:
            try:
                logger.info(f"Пробуем альтернативный подход для {api_condition_type}")
                
                column_letter = chr(65 + column)  
                
                if api_condition_type == "NUMBER_GREATER_THAN_EQ":
                    formula = f"={column_letter}{start_row + 1}>={condition_value}"
                elif api_condition_type == "NUMBER_EQ":
                    formula = f"={column_letter}{start_row + 1}={condition_value.split('.')[0]}"
                else:
                    formula = f"={column_letter}{start_row + 1}>{condition_value}"
                
                alternative_rule = {
                    "ranges": [{
                        "sheetId": sheet_id,
                        "startRowIndex": start_row,
                        "endRowIndex": end_row,
                        "startColumnIndex": column,
                        "endColumnIndex": column + 1
                    }],
                    "booleanRule": {
                        "condition": {
                            "type": "CUSTOM_FORMULA",
                            "values": [{"userEnteredValue": formula}]
                        },
                        "format": {"backgroundColor": color}
                    }
                }
                
                alternative_request = {"addConditionalFormatRule": {"rule": alternative_rule, "index": 0}}
                alternative_body = {"requests": [alternative_request]}
                
                _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=alternative_body).execute()
                logger.info(f"Успешно применено альтернативное форматирование для колонки {column} с формулой: {formula}")
                
            except Exception as e2:
                logger.error(f"Альтернативное форматирование также не удалось для колонки {column}: {e2}")


_lot_uuid_cache = {}
_uuid_cache_loaded = False

def _load_uuid_cache():
    global _lot_uuid_cache, _uuid_cache_loaded
    
    if _uuid_cache_loaded:
        return
    
    try:
        logger.info("🔄 Загрузка кеша UUID лотов...")
        result = _svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range="lots_all!A:R"
        ).execute()
        
        values = result.get('values', [])
        
        for row in values[1:]:  
            if len(row) > 17 and len(row) > 0:
                lot_id = str(row[0]).strip()
                lot_uuid = str(row[17]).strip()
                _lot_uuid_cache[lot_id] = lot_uuid
        
        _uuid_cache_loaded = True
        logger.info(f"✅ Загружен кеш UUID для {len(_lot_uuid_cache)} лотов")
        
    except Exception as e:
        logger.error(f"❌ Ошибка загрузки кеша UUID: {e}")
        _uuid_cache_loaded = True  

def _get_uuid_for_lot_id(lot_id: str) -> str:
    """ИСПРАВЛЕНО: Получает UUID из кеша без API запросов"""
    global _lot_uuid_cache, _uuid_cache_loaded
    
    # Загружаем кеш если еще не загружен
    if not _uuid_cache_loaded:
        _load_uuid_cache()
    
    # Ищем в кеше
    if lot_id in _lot_uuid_cache:
        return _lot_uuid_cache[lot_id]
    
    logger.warning(f"❌ UUID не найден в кеше для лота {lot_id}")
    return lot_id  # Возвращаем ID как есть

def push_offers(sheet_name: str, offers: List[Offer]):
    """
    ИСПРАВЛЕННАЯ версия с правильной нумерацией и порядком колонок
    """
    logger.info(f"📝 ДИАГНОСТИКА push_offers для {sheet_name}:")
    logger.info(f"   Получено объявлений: {len(offers)}")
    
    if not offers:
        logger.warning(f"❌ Пустой список объявлений для листа {sheet_name}")
        return
    
    try:
        # Валидация и дедупликация
        valid_offers = []
        invalid_reasons = []
        
        for offer in offers:
            # Проверяем базовые требования
            if not hasattr(offer, 'lot_uuid') or not offer.lot_uuid:
                invalid_reasons.append(f"ID {offer.id}: нет lot_uuid")
                continue
                
            if offer.area <= 0:
                invalid_reasons.append(f"ID {offer.id}: площадь {offer.area} <= 0")
                continue
                
            if not offer.address or len(offer.address.strip()) < 5:
                invalid_reasons.append(f"ID {offer.id}: некорректный адрес '{offer.address}'")
                continue
                
            valid_offers.append(offer)
        
        # Получаем существующие данные для определения стартового номера
        try:
            existing_values = _svc.spreadsheets().values().get(
                spreadsheetId=GSHEET_ID,
                range=sheet_name
            ).execute()
            
            existing_data = existing_values.get('values', [])
            # Определяем следующий номер строки (начинаем с 1, учитываем заголовок)
            next_row_number = len(existing_data) if len(existing_data) > 1 else 1
            
            existing_ids = set()
            # ID объявления в колонке J (индекс 9)
            id_column_index = 9
            for row in existing_data[1:] if len(existing_data) > 1 else []:
                if len(row) > id_column_index and row[id_column_index]:
                    existing_ids.add(str(row[id_column_index]).strip())
            
            logger.info(f"   📊 Существующих ID в таблице: {len(existing_ids)}")
            logger.info(f"   📊 Следующий номер строки: {next_row_number}")
            
        except Exception as e:
            logger.warning(f"Не удалось загрузить существующие данные: {e}")
            existing_ids = set()
            next_row_number = 1
        
        # Фильтруем дубликаты
        new_offers = []
        duplicate_count = 0
        
        for offer in valid_offers:
            if str(offer.id) in existing_ids:
                duplicate_count += 1
                logger.debug(f"   🔄 Дубликат: ID {offer.id}")
            else:
                new_offers.append(offer)
        
        if not new_offers:
            logger.info(f"✅ Все объявления уже существуют в {sheet_name}")
            return
        
        # ИСПРАВЛЕНО: Подготавливаем данные с правильной нумерацией
        rows_to_add = []
        
        for i, offer in enumerate(new_offers):
            try:
                # ИСПРАВЛЕНО: Упрощенная логика - lot_uuid всегда содержит UUID
                if hasattr(offer, 'lot_uuid') and offer.lot_uuid:
                    uuid_to_record = str(offer.lot_uuid).strip()
                    logger.debug(f"   UUID для записи: {uuid_to_record[:8]}...")
                else:
                    uuid_to_record = ""
                    logger.warning(f"   ❌ Объявление ID={offer.id} не имеет lot_uuid!")
                
                row_data = [
                    next_row_number + i,     # № 
                    offer.address,           # Адрес
                    getattr(offer, 'district', ''),  # Район
                    offer.area,              # Площадь, м²
                    _safe_parse_float(getattr(offer, 'price_per_sqm', 0)),  # Цена за м²
                    offer.price,             # Общая стоимость, ₽
                    _safe_parse_float(getattr(offer, 'distance_to_lot', 0)),  # Расстояние, км
                    offer.url,               # Ссылка
                    uuid_to_record,          # ИСПРАВЛЕНО: UUID лота (не ID!)
                    str(offer.id)            # ID объявления
                ]
                
                rows_to_add.append(row_data)
                
            except Exception as e:
                logger.error(f"❌ Ошибка формирования строки для объявления {offer.id}: {e}")
        
        if not rows_to_add:
            logger.warning(f"❌ Не удалось сформировать строки для добавления в {sheet_name}")
            return
        
        # Добавляем данные в таблицу
        logger.info(f"📝 Добавление {len(rows_to_add)} строк в {sheet_name}")
        
        result = _append(sheet_name, rows_to_add)
        
        if result and 'updates' in result:
            updated_cells = result['updates'].get('updatedCells', 0)
            logger.info(f"✅ Успешно добавлено {len(rows_to_add)} объявлений в {sheet_name}")
            logger.info(f"   📊 Обновлено ячеек: {updated_cells}")
        
        # Дополнительная проверка
        try:
            updated_values = _svc.spreadsheets().values().get(
                spreadsheetId=GSHEET_ID,
                range=sheet_name
            ).execute()
            
            updated_data = updated_values.get('values', [])
            total_rows = len(updated_data) - 1 if len(updated_data) > 1 else 0
            
            logger.info(f"   ✅ Проверка: всего строк в таблице {sheet_name}: {total_rows}")
            
        except Exception as e:
            logger.warning(f"Не удалось проверить результат добавления: {e}")
        
    except Exception as e:
        logger.error(f"❌ Ошибка при добавлении объявлений в {sheet_name}: {e}")
        raise




def push_district_stats(district_stats: Dict[str, int]):
    """Push district offer count statistics to a separate sheet."""
    if not district_stats:
        logger.warning("Попытка отправить пустую статистику по районам")
        district_stats = {"Москва": 0}  # Заглушка, чтобы не было пустого списка
    
    rows = []
    for district, count in district_stats.items():
        rows.append([district, count])
    
    if not rows:
        logger.warning("После обработки получен пустой список районов")
        rows = [["Москва", 0]]  # Вторая защита от пустого списка
        
    _append("district_stats", rows)

# Вспомогательная функция для форматирования дат
def format_date(dt):
    """Форматирует дату в строковый формат для Excel"""
    return dt.strftime('%Y-%m-%d %H:%M:%S') if dt else ""


def push_custom_data(sheet_name: str, rows: List[List[Any]]):
    """Вспомогательная функция для выгрузки произвольных данных в указанный лист Google Sheets."""
    try:
        # Проверяем существование листа
        sheets_metadata = _svc.spreadsheets().get(spreadsheetId=GSHEET_ID).execute()
        sheet_exists = any(sheet['properties']['title'] == sheet_name for sheet in sheets_metadata['sheets'])
        
        if not sheet_exists:
            logger.info(f"Лист '{sheet_name}' не найден. Создаем новый лист.")
            body = {
                'requests': [{
                    'addSheet': {
                        'properties': {
                            'title': sheet_name,
                            'gridProperties': {
                                'frozenRowCount': 1
                            }
                        }
                    }
                }]
            }
            _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
        
        # Очищаем лист и вставляем данные
        _svc.spreadsheets().values().clear(
            spreadsheetId=GSHEET_ID,
            range=sheet_name
        ).execute()
        
        _append(sheet_name, rows)
        logger.info(f"Данные успешно выгружены в лист '{sheet_name}'")
        
        # Автоподбор ширины колонок
        sheet_id = next((s['properties']['sheetId'] for s in sheets_metadata['sheets'] 
                      if s['properties']['title'] == sheet_name), None)
        
        if sheet_id:
            auto_resize_request = {
                "requests": [
                    {
                        "autoResizeDimensions": {
                            "dimensions": {
                                "sheetId": sheet_id,
                                "dimension": "COLUMNS",
                                "startIndex": 0,
                                "endIndex": len(rows[0]) if rows else 10
                            }
                        }
                    }
                ]
            }
            _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=auto_resize_request).execute()
    
    except Exception as e:
        logger.error(f"Ошибка при выгрузке данных в лист '{sheet_name}': {e}")


def setup_lots_all_header():
    """Создает или обновляет заголовки в таблице лотов."""
    sheet_name = "lots_all"
    logger.info(f"Настройка заголовков для таблицы {sheet_name}")
    
    headers = [
        "№", "Название", "Адрес", "Район", "Категория", "Площадь, м²", 
        "Текущая ставка, ₽/м²", "Рыночная ставка, ₽/м²", "Общая стоимость (торги), ₽", 
        "Общая стоимость (рыночная), ₽", "Капитализация, ₽", "Капитализация, %",
        "ГАП (рыночный), ₽/год", "Доходность (рыночная), %", "Аукцион", "Документ", 
        "URL аукциона", "UUID (technical)", "Категория размера", "Наличие подвала", "Верхний этаж",
        "Найдено предл. продажи", "Найдено предл. аренды",
        "Отфильтровано предл. продажи", "Отфильтровано предл. аренды",
        "Плюсик за аренду", "Плюсик за продажу", "Всего плюсиков", "Статус", "Номер лота в ТГ", "Дата сохранения", "Категория лота",
        "Категория с торгов", "Капитализация без учета офисов", "Процент капитализации без учета офисов",# Новые колонки
    ]
    
    try:
        # Проверяем существование листа
        sheets_metadata = _svc.spreadsheets().get(spreadsheetId=GSHEET_ID).execute()
        sheet_exists = any(sheet['properties']['title'] == sheet_name for sheet in sheets_metadata['sheets'])
        
        if sheet_exists:
            # Лист существует - обновляем только заголовки
            logger.info(f"Лист {sheet_name} существует, обновляем заголовки")
            
            # Получаем текущие данные первой строки
            result = _svc.spreadsheets().values().get(
                spreadsheetId=GSHEET_ID,
                range=f"{sheet_name}!A1:Z1"
            ).execute()
            
            # Очищаем первую строку
            _svc.spreadsheets().values().clear(
                spreadsheetId=GSHEET_ID,
                range=f"{sheet_name}!A1:Z1"
            ).execute()
            
            # Добавляем заголовки в первую строку
            _svc.spreadsheets().values().update(
                spreadsheetId=GSHEET_ID,
                range=f"{sheet_name}!A1",
                valueInputOption="USER_ENTERED",
                body={"values": [headers]}
            ).execute()
            
            # Делаем первую строку жирной и замороженной
            sheet_id = next((sheet['properties']['sheetId'] for sheet in sheets_metadata['sheets'] 
                          if sheet['properties']['title'] == sheet_name), None)
            
            if sheet_id:
                body = {
                    "requests": [
                        {
                            "repeatCell": {
                                "range": {
                                    "sheetId": sheet_id,
                                    "startRowIndex": 0,
                                    "endRowIndex": 1
                                },
                                "cell": {
                                    "userEnteredFormat": {
                                        "textFormat": {"bold": True},
                                        "backgroundColor": {"red": 0.9, "green": 0.9, "blue": 0.9}
                                    }
                                },
                                "fields": "userEnteredFormat(textFormat,backgroundColor)"
                            }
                        },
                        {
                            "updateSheetProperties": {
                                "properties": {
                                    "sheetId": sheet_id,
                                    "gridProperties": {
                                        "frozenRowCount": 1
                                    }
                                },
                                "fields": "gridProperties.frozenRowCount"
                            }
                        }
                    ]
                }
                _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
        else:
            # Лист не существует - создаем его с заголовками
            logger.info(f"Лист {sheet_name} не существует, создаем новый")
            body = {
                'requests': [{
                    'addSheet': {
                        'properties': {
                            'title': sheet_name,
                            'gridProperties': {
                                'frozenRowCount': 1
                            }
                        }
                    }
                }]
            }
            _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
            
            # Добавляем заголовки в первую строку
            _svc.spreadsheets().values().update(
                spreadsheetId=GSHEET_ID,
                range=f"{sheet_name}!A1",
                valueInputOption="USER_ENTERED",
                body={"values": [headers]}
            ).execute()
            
            # Форматируем заголовки
            sheet_id = next((sheet['properties']['sheetId'] for sheet in sheets_metadata['sheets'] 
                          if sheet['properties']['title'] == sheet_name), None)
            
            if sheet_id:
                body = {
                    "requests": [
                        {
                            "repeatCell": {
                                "range": {
                                    "sheetId": sheet_id,
                                    "startRowIndex": 0,
                                    "endRowIndex": 1
                                },
                                "cell": {
                                    "userEnteredFormat": {
                                        "textFormat": {"bold": True},
                                        "backgroundColor": {"red": 0.9, "green": 0.9, "blue": 0.9}
                                    }
                                },
                                "fields": "userEnteredFormat(textFormat,backgroundColor)"
                            }
                        }
                    ]
                }
                _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
        
        logger.info(f"Заголовки для таблицы {sheet_name} успешно настроены")
        return True
        
    except Exception as e:
        logger.error(f"Ошибка при настройке заголовков для {sheet_name}: {e}")
        return False


def setup_cian_sale_all_header():
    """Создает или обновляет заголовки в таблице объявлений о продаже."""
    sheet_name = "cian_sale_all"
    logger.info(f"Настройка заголовков для таблицы {sheet_name}")
    
    # ИСПРАВЛЕНО: правильный порядок колонок
    headers = [
        "№", "Адрес", "Район", "Площадь, м²", "Цена за м²", 
        "Общая стоимость, ₽", "Расстояние, км", "Ссылка", "UUID лота", "ID объявления"
    ]
    
    try:
        # Проверяем существование листа
        sheets_metadata = _svc.spreadsheets().get(spreadsheetId=GSHEET_ID).execute()
        sheet_exists = any(sheet['properties']['title'] == sheet_name for sheet in sheets_metadata['sheets'])
        
        if sheet_exists:
            # Лист существует - обновляем только заголовки
            logger.info(f"Лист {sheet_name} существует, обновляем заголовки")
            
            # Очищаем первую строку
            _svc.spreadsheets().values().clear(
                spreadsheetId=GSHEET_ID,
                range=f"{sheet_name}!A1:J1"
            ).execute()
            
            # Добавляем заголовки в первую строку
            _svc.spreadsheets().values().update(
                spreadsheetId=GSHEET_ID,
                range=f"{sheet_name}!A1",
                valueInputOption="USER_ENTERED",
                body={"values": [headers]}
            ).execute()
            
            # Делаем первую строку жирной и замороженной
            sheet_id = next((sheet['properties']['sheetId'] for sheet in sheets_metadata['sheets'] 
                          if sheet['properties']['title'] == sheet_name), None)
            
            if sheet_id:
                body = {
                    "requests": [
                        {
                            "repeatCell": {
                                "range": {
                                    "sheetId": sheet_id,
                                    "startRowIndex": 0,
                                    "endRowIndex": 1
                                },
                                "cell": {
                                    "userEnteredFormat": {
                                        "textFormat": {"bold": True},
                                        "backgroundColor": {"red": 0.9, "green": 0.9, "blue": 0.9}
                                    }
                                },
                                "fields": "userEnteredFormat(textFormat,backgroundColor)"
                            }
                        },
                        {
                            "updateSheetProperties": {
                                "properties": {
                                    "sheetId": sheet_id,
                                    "gridProperties": {
                                        "frozenRowCount": 1
                                    }
                                },
                                "fields": "gridProperties.frozenRowCount"
                            }
                        }
                    ]
                }
                _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
        else:
            # Лист не существует - создаем его с заголовками
            logger.info(f"Лист {sheet_name} не существует, создаем новый")
            body = {
                'requests': [{
                    'addSheet': {
                        'properties': {
                            'title': sheet_name,
                            'gridProperties': {
                                'frozenRowCount': 1
                            }
                        }
                    }
                }]
            }
            _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
            
            # Добавляем заголовки в первую строку
            _svc.spreadsheets().values().update(
                spreadsheetId=GSHEET_ID,
                range=f"{sheet_name}!A1",
                valueInputOption="USER_ENTERED",
                body={"values": [headers]}
            ).execute()
            
            # Форматируем заголовки
            sheet_id = next((sheet['properties']['sheetId'] for sheet in sheets_metadata['sheets'] 
                          if sheet['properties']['title'] == sheet_name), None)
            
            if sheet_id:
                body = {
                    "requests": [
                        {
                            "repeatCell": {
                                "range": {
                                    "sheetId": sheet_id,
                                    "startRowIndex": 0,
                                    "endRowIndex": 1
                                },
                                "cell": {
                                    "userEnteredFormat": {
                                        "textFormat": {"bold": True},
                                        "backgroundColor": {"red": 0.9, "green": 0.9, "blue": 0.9}
                                    }
                                },
                                "fields": "userEnteredFormat(textFormat,backgroundColor)"
                            }
                        }
                    ]
                }
                _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
        
        logger.info(f"Заголовки для таблицы {sheet_name} успешно настроены")
        return True
        
    except Exception as e:
        logger.error(f"Ошибка при настройке заголовков для {sheet_name}: {e}")
        return False


def setup_cian_rent_all_header():
    """Создает или обновляет заголовки в таблице объявлений об аренде."""
    sheet_name = "cian_rent_all"
    logger.info(f"Настройка заголовков для таблицы {sheet_name}")
    
    # ИСПРАВЛЕНО: правильный порядок колонок
    headers = [
        "№", "Адрес", "Район", "Площадь, м²", "Цена за м²", 
        "Общая стоимость, ₽", "Расстояние, км", "Ссылка", "UUID лота", "ID объявления"
    ]
    
    try:
        # Проверяем существование листа
        sheets_metadata = _svc.spreadsheets().get(spreadsheetId=GSHEET_ID).execute()
        sheet_exists = any(sheet['properties']['title'] == sheet_name for sheet in sheets_metadata['sheets'])
        
        if sheet_exists:
            # Лист существует - обновляем только заголовки
            logger.info(f"Лист {sheet_name} существует, обновляем заголовки")
            
            # Очищаем первую строку
            _svc.spreadsheets().values().clear(
                spreadsheetId=GSHEET_ID,
                range=f"{sheet_name}!A1:J1"
            ).execute()
            
            # Добавляем заголовки в первую строку
            _svc.spreadsheets().values().update(
                spreadsheetId=GSHEET_ID,
                range=f"{sheet_name}!A1",
                valueInputOption="USER_ENTERED",
                body={"values": [headers]}
            ).execute()
            
            # Делаем первую строку жирной и замороженной
            sheet_id = next((sheet['properties']['sheetId'] for sheet in sheets_metadata['sheets'] 
                          if sheet['properties']['title'] == sheet_name), None)
            
            if sheet_id:
                body = {
                    "requests": [
                        {
                            "repeatCell": {
                                "range": {
                                    "sheetId": sheet_id,
                                    "startRowIndex": 0,
                                    "endRowIndex": 1
                                },
                                "cell": {
                                    "userEnteredFormat": {
                                        "textFormat": {"bold": True},
                                        "backgroundColor": {"red": 0.9, "green": 0.9, "blue": 0.9}
                                    }
                                },
                                "fields": "userEnteredFormat(textFormat,backgroundColor)"
                            }
                        },
                        {
                            "updateSheetProperties": {
                                "properties": {
                                    "sheetId": sheet_id,
                                    "gridProperties": {
                                        "frozenRowCount": 1
                                    }
                                },
                                "fields": "gridProperties.frozenRowCount"
                            }
                        }
                    ]
                }
                _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
        else:
            # Лист не существует - создаем его с заголовками
            logger.info(f"Лист {sheet_name} не существует, создаем новый")
            body = {
                'requests': [{
                    'addSheet': {
                        'properties': {
                            'title': sheet_name,
                            'gridProperties': {
                                'frozenRowCount': 1
                            }
                        }
                    }
                }]
            }
            _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
            
            # Добавляем заголовки в первую строку
            _svc.spreadsheets().values().update(
                spreadsheetId=GSHEET_ID,
                range=f"{sheet_name}!A1",
                valueInputOption="USER_ENTERED",
                body={"values": [headers]}
            ).execute()
            
            # Форматируем заголовки
            sheet_id = next((sheet['properties']['sheetId'] for sheet in sheets_metadata['sheets'] 
                          if sheet['properties']['title'] == sheet_name), None)
            
            if sheet_id:
                body = {
                    "requests": [
                        {
                            "repeatCell": {
                                "range": {
                                    "sheetId": sheet_id,
                                    "startRowIndex": 0,
                                    "endRowIndex": 1
                                },
                                "cell": {
                                    "userEnteredFormat": {
                                        "textFormat": {"bold": True},
                                        "backgroundColor": {"red": 0.9, "green": 0.9, "blue": 0.9}
                                    }
                                },
                                "fields": "userEnteredFormat(textFormat,backgroundColor)"
                            }
                        }
                    ]
                }
                _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
        
        logger.info(f"Заголовки для таблицы {sheet_name} успешно настроены")
        return True
        
    except Exception as e:
        logger.error(f"Ошибка при настройке заголовков для {sheet_name}: {e}")
        return False


def setup_all_headers():
    """Настраивает заголовки во всех основных таблицах."""
    logger.info("Настраиваем заголовки во всех таблицах...")
    setup_lots_all_header()
    setup_cian_sale_all_header()
    setup_cian_rent_all_header()
    logger.info("Настройка заголовков завершена")

setup_all_headers()


import csv
import pandas as pd


def export_lots_to_csv(sheet_name: str = "lots_all") -> str:
    """Выгружает указанный лист Google Sheets в CSV-файл и возвращает путь к файлу"""
    result = _svc.spreadsheets().values().get(
        spreadsheetId=GSHEET_ID,
        range=f"{sheet_name}"
    ).execute()
    values = result.get('values', [])
    filename = f"{sheet_name}.csv"
    with open(filename, "w", encoding="utf-8", newline='') as f:
        writer = csv.writer(f)
        writer.writerows(values)
    logger.info(f"✅ Таблица {sheet_name} выгружена в {filename}")
    return filename

def export_lots_to_xlsx(sheet_name: str = "lots_all") -> str:
    """Выгружает указанный лист Google Sheets в XLSX-файл и возвращает путь к файлу"""
    result = _svc.spreadsheets().values().get(
        spreadsheetId=GSHEET_ID,
        range=f"{sheet_name}"
    ).execute()
    values = result.get('values', [])
    filename = f"{sheet_name}.xlsx"
    df = pd.DataFrame(values[1:], columns=values[0] if values else [])
    df.to_excel(filename, index=False)
    logger.info(f"✅ Таблица {sheet_name} выгружена в {filename}")
    return filename



def export_sale_to_csv(sheet_name: str = "cian_sale_all") -> str:
    """Выгружает указанный лист Google Sheets в CSV-файл и возвращает путь к файлу"""
    result = _svc.spreadsheets().values().get(
        spreadsheetId=GSHEET_ID,
        range=f"{sheet_name}"
    ).execute()
    values = result.get('values', [])
    filename = f"{sheet_name}.csv"
    with open(filename, "w", encoding="utf-8", newline='') as f:
        writer = csv.writer(f)
        writer.writerows(values)
    logger.info(f"✅ Таблица {sheet_name} выгружена в {filename}")
    return filename

def export_sale_to_xlsx(sheet_name: str = "cian_sale_all") -> str:
    """Выгружает указанный лист Google Sheets в XLSX-файл и возвращает путь к файлу"""
    result = _svc.spreadsheets().values().get(
        spreadsheetId=GSHEET_ID,
        range=f"{sheet_name}"
    ).execute()
    values = result.get('values', [])
    filename = f"{sheet_name}.xlsx"
    df = pd.DataFrame(values[1:], columns=values[0] if values else [])
    df.to_excel(filename, index=False)
    logger.info(f"✅ Таблица {sheet_name} выгружена в {filename}")
    return filename




def export_rent_to_csv(sheet_name: str = "cian_rent_all") -> str:
    """Выгружает указанный лист Google Sheets в CSV-файл и возвращает путь к файлу"""
    result = _svc.spreadsheets().values().get(
        spreadsheetId=GSHEET_ID,
        range=f"{sheet_name}"
    ).execute()
    values = result.get('values', [])
    filename = f"{sheet_name}.csv"
    with open(filename, "w", encoding="utf-8", newline='') as f:
        writer = csv.writer(f)
        writer.writerows(values)
    logger.info(f"✅ Таблица {sheet_name} выгружена в {filename}")
    return filename

def export_rent_to_xlsx(sheet_name: str = "cian_rent_all") -> str:
    """Выгружает указанный лист Google Sheets в XLSX-файл и возвращает путь к файлу"""
    result = _svc.spreadsheets().values().get(
        spreadsheetId=GSHEET_ID,
        range=f"{sheet_name}"
    ).execute()
    values = result.get('values', [])
    filename = f"{sheet_name}.xlsx"
    df = pd.DataFrame(values[1:], columns=values[0] if values else [])
    df.to_excel(filename, index=False)
    logger.info(f"✅ Таблица {sheet_name} выгружена в {filename}")
    return filename




def find_lots_by_date(date_str: str) -> List[Lot]:
    """Возвращает все лоты с указанной датой сохранения (например, '23.07.2025')"""
    from uuid import UUID
    lots = []
    try:
        result = _svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range="lots_all!A2:AI1000"
        ).execute()
        values = result.get('values', [])
        for row in values:
            # Индекс столбца с датой сохранения (AE = 31, если считать с 0)
            if len(row) > 30 and row[30] == date_str:
                # Минимальный парсинг лота (добавь нужные поля по аналогии с find_lot_by_uuid)
                # ИСПРАВЛЕНО: Парсим ПОЛНЫЙ номер лота включая суффикс
                def extract_full_notice_number(name_field, notice_field):
                    """
                    Извлекает полный номер лота из названия или поля документа
                    """
                    # Сначала проверяем поле "Документ" (колонка P)
                    if notice_field and str(notice_field).strip():
                        return str(notice_field).strip()
                    
                    # Если поле документа пустое, ищем в названии
                    if name_field:
                        import re
                        # Ищем паттерн номера лота в названии
                        # Номер может быть в формате: 21000004710000018925_1
                        match = re.search(r'№\s*(\d+(?:_\d+)?)', str(name_field))
                        if match:
                            return match.group(1)
                        
                        # Альтернативный поиск - просто длинное число с возможным суффиксом
                        match = re.search(r'(\d{15,}_\d+|\d{15,})', str(name_field))
                        if match:
                            return match.group(1)
                    
                    return ""
                
                # Улучшенная функция парсинга
                def safe_float(value, default=0.0):
                    if not value:
                        return default
                    try:
                        import re
                        clean_value = re.sub(r'[^0-9.,]', '', str(value))
                        clean_value = clean_value.replace(',', '.')
                        if clean_value.count('.') > 1:
                            parts = clean_value.split('.')
                            clean_value = ''.join(parts[:-1]) + '.' + parts[-1]
                        return float(clean_value) if clean_value else default
                    except:
                        return default
                
                def safe_int(value, default=0):
                    try:
                        return int(float(safe_float(value, default)))
                    except:
                        return default
                
                # ИСПРАВЛЕНО: Извлекаем полный номер лота
                full_notice_number = extract_full_notice_number(
                    row[1] if len(row) > 1 else "",  # Название лота
                    row[15] if len(row) > 15 else ""  # Поле "Документ"
                )
                
                # Основные поля лота
                lot = Lot(
                    id=safe_int(row[0], 1) if len(row) > 0 else 1,
                    name=row[1] if len(row) > 1 else "",
                    address=row[2] if len(row) > 2 else "",
                    coords=None,
                    area=safe_float(row[5]) if len(row) > 5 else 0.0,
                    price=safe_float(row[8]) if len(row) > 8 else 0.0,
                    notice_number=full_notice_number,  # ИСПРАВЛЕНО: Полный номер с суффиксом
                    lot_number=safe_int(row[0], 1),
                    auction_type=row[14] if len(row) > 14 else "",
                    sale_type="",
                    law_reference="",
                    application_start=datetime.now(),
                    application_end=datetime.now(),
                    auction_start=datetime.now(),
                    cadastral_number="",
                    property_category=row[4] if len(row) > 4 else "",
                    ownership_type="",
                    auction_step=0.0,
                    deposit=0.0,
                    recipient="",
                    recipient_inn="",
                    recipient_kpp="",
                    bank_name="",
                    bank_bic="",
                    bank_account="",
                    correspondent_account="",
                    auction_url=row[16] if len(row) > 16 else "",
                    uuid=row[17],
                    district=row[3] if len(row) > 3 else "",
                )
                
                # Остальные метрики остаются как есть...
                if len(row) > 6:
                    lot.current_price_per_sqm = safe_float(row[6])
                
                if len(row) > 7:
                    lot.market_price_per_sqm = safe_float(row[7])
                
                if len(row) > 9:
                    lot.market_value = safe_float(row[9])
                
                if len(row) > 10:
                    lot.capitalization_rub = safe_float(row[10])
                
                if len(row) > 11:
                    lot.capitalization_percent = safe_float(row[11])
                
                if len(row) > 12:
                    lot.monthly_gap = safe_float(row[12])
                
                if len(row) > 13:
                    lot.annual_yield_percent = safe_float(row[13])
                
                # Категория размера
                if len(row) > 18:
                    lot.classification.size_category = row[18]
                
                # Подвал и верхний этаж
                if len(row) > 19:
                    lot.classification.has_basement = str(row[19]).lower() in ['да', 'yes', '1', 'true']
                
                if len(row) > 20:
                    lot.classification.is_top_floor = str(row[20]).lower() in ['да', 'yes', '1', 'true']
                
                # Счетчики предложений
                if len(row) > 21:
                    lot.sale_offers_count = safe_int(row[21])
                
                if len(row) > 22:
                    lot.rent_offers_count = safe_int(row[22])
                
                if len(row) > 23:
                    lot.filtered_sale_offers_count = safe_int(row[23])
                
                if len(row) > 24:
                    lot.filtered_rent_offers_count = safe_int(row[24])
                
                # Плюсики
                if len(row) > 25:
                    lot.plus_rental = safe_int(row[25])
                
                if len(row) > 26:
                    lot.plus_sale = safe_int(row[26])
                
                if len(row) > 27:
                    lot.plus_count = safe_int(row[27])
                
                # Статус
                if len(row) > 28:
                    lot.status = row[28]
                
                if len(row) > 29:
                    lot.daily_lot_number = row[29]
                
                if (len(row) > 30):
                    lot.lot_date = row[30]
                
                if(len(row)>31):
                    lot.category = row[31]

                if(len(row)>32):
                    lot.property_category = row[32]

                if(len(row)>33):
                    lot.capitalization_without_offices = safe_float(row[33])

                if(len(row)>34):
                    lot.capitalization_without_offices_percent = safe_float(row[34])
                # Восстанавливаем остальные метрики по необходимости
                lots.append(lot)
        return lots
    except Exception as e:
        logger.error(f"Ошибка поиска лотов по дате: {e}")
        return []

def find_lot_by_uuid(uuid: str) -> Optional[Lot]:
    """Поиск лота по UUID в Google Sheets с полным парсингом метрик"""
    try:
        result = _svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range="lots_all!A2:AI1000"
        ).execute()
        
        values = result.get('values', [])
        
        for row in values:
            if len(row) > 17 and str(row[17]) == str(uuid):
                logger.info(f"✅ Найден лот по UUID {uuid[:8]}...")
                
                # ИСПРАВЛЕНО: Парсим ПОЛНЫЙ номер лота включая суффикс
                def extract_full_notice_number(name_field, notice_field):
                    """
                    Извлекает полный номер лота из названия или поля документа
                    """
                    # Сначала проверяем поле "Документ" (колонка P)
                    if notice_field and str(notice_field).strip():
                        return str(notice_field).strip()
                    
                    # Если поле документа пустое, ищем в названии
                    if name_field:
                        import re
                        # Ищем паттерн номера лота в названии
                        # Номер может быть в формате: 21000004710000018925_1
                        match = re.search(r'№\s*(\d+(?:_\d+)?)', str(name_field))
                        if match:
                            return match.group(1)
                        
                        # Альтернативный поиск - просто длинное число с возможным суффиксом
                        match = re.search(r'(\d{15,}_\d+|\d{15,})', str(name_field))
                        if match:
                            return match.group(1)
                    
                    return ""
                
                # Улучшенная функция парсинга
                def safe_float(value, default=0.0):
                    if not value:
                        return default
                    try:
                        import re
                        clean_value = re.sub(r'[^0-9.,]', '', str(value))
                        clean_value = clean_value.replace(',', '.')
                        if clean_value.count('.') > 1:
                            parts = clean_value.split('.')
                            clean_value = ''.join(parts[:-1]) + '.' + parts[-1]
                        return float(clean_value) if clean_value else default
                    except:
                        return default
                
                def safe_int(value, default=0):
                    try:
                        return int(float(safe_float(value, default)))
                    except:
                        return default
                
                # ИСПРАВЛЕНО: Извлекаем полный номер лота
                full_notice_number = extract_full_notice_number(
                    row[1] if len(row) > 1 else "",  # Название лота
                    row[15] if len(row) > 15 else ""  # Поле "Документ"
                )
                
                # Основные поля лота
                lot = Lot(
                    id=safe_int(row[0], 1) if len(row) > 0 else 1,
                    name=row[1] if len(row) > 1 else "",
                    address=row[2] if len(row) > 2 else "",
                    coords=None,
                    area=safe_float(row[5]) if len(row) > 5 else 0.0,
                    price=safe_float(row[8]) if len(row) > 8 else 0.0,
                    notice_number=full_notice_number,  # ИСПРАВЛЕНО: Полный номер с суффиксом
                    lot_number=safe_int(row[0], 1),
                    auction_type=row[14] if len(row) > 14 else "",
                    sale_type="",
                    law_reference="",
                    application_start=datetime.now(),
                    application_end=datetime.now(),
                    auction_start=datetime.now(),
                    cadastral_number="",
                    property_category=row[4] if len(row) > 4 else "",
                    ownership_type="",
                    auction_step=0.0,
                    deposit=0.0,
                    recipient="",
                    recipient_inn="",
                    recipient_kpp="",
                    bank_name="",
                    bank_bic="",
                    bank_account="",
                    correspondent_account="",
                    auction_url=row[16] if len(row) > 16 else "",
                    uuid=UUID(uuid),
                    district=row[3] if len(row) > 3 else "",
                )
                
                # Остальные метрики остаются как есть...
                if len(row) > 6:
                    lot.current_price_per_sqm = safe_float(row[6])
                
                if len(row) > 7:
                    lot.market_price_per_sqm = safe_float(row[7])
                
                if len(row) > 9:
                    lot.market_value = safe_float(row[9])
                
                if len(row) > 10:
                    lot.capitalization_rub = safe_float(row[10])
                
                if len(row) > 11:
                    lot.capitalization_percent = safe_float(row[11])
                
                if len(row) > 12:
                    lot.monthly_gap = safe_float(row[12])
                
                if len(row) > 13:
                    lot.annual_yield_percent = safe_float(row[13])
                
                # Категория размера
                if len(row) > 18:
                    lot.classification.size_category = row[18]
                
                # Подвал и верхний этаж
                if len(row) > 19:
                    lot.classification.has_basement = str(row[19]).lower() in ['да', 'yes', '1', 'true']
                
                if len(row) > 20:
                    lot.classification.is_top_floor = str(row[20]).lower() in ['да', 'yes', '1', 'true']
                
                # Счетчики предложений
                if len(row) > 21:
                    lot.sale_offers_count = safe_int(row[21])
                
                if len(row) > 22:
                    lot.rent_offers_count = safe_int(row[22])
                
                if len(row) > 23:
                    lot.filtered_sale_offers_count = safe_int(row[23])
                
                if len(row) > 24:
                    lot.filtered_rent_offers_count = safe_int(row[24])
                
                # Плюсики
                if len(row) > 25:
                    lot.plus_rental = safe_int(row[25])
                
                if len(row) > 26:
                    lot.plus_sale = safe_int(row[26])
                
                if len(row) > 27:
                    lot.plus_count = safe_int(row[27])
                
                # Статус
                if len(row) > 28:
                    lot.status = row[28]
                
                if len(row) > 29:
                    lot.daily_lot_number = row[29]
                
                if (len(row) > 30):
                    lot.lot_date = row[30]

                if(len(row)>31):
                    lot.category = row[31]

                if(len(row)>32):
                    lot.property_category = row[32]

                if(len(row)>33):
                    lot.capitalization_without_offices = row[33]

                if(len(row)>34):
                    lot.capitalization_without_offices_percent = row[34]
                
                logger.info(f"📊 Лот загружен с метриками: "
                          f"доходность={lot.annual_yield_percent:.2f}%, "
                          f"капитализация={lot.capitalization_rub:,.0f}₽, "
                          f"плюсиков={lot.plus_count}")
                
                # ОТЛАДКА: Проверяем номер лота
                logger.info(f"🔢 Номер лота: '{lot.notice_number}'")
                
                return lot
        
        logger.warning(f"❌ Лот с UUID {uuid} не найден")
        return None
        
    except Exception as e:
        logger.error(f"❌ Ошибка поиска лота: {e}")
        return None


def find_analogs_in_sheets(lot_uuid: str, radius_km: float = 3.0) -> List[Offer]:
    """
    ИСПРАВЛЕНО: Поиск аналогов для лота по UUID в листах cian_sale_all и cian_rent_all
    """
    try:
        logger.info(f"Поиск аналогов для лота {lot_uuid} в Google Sheets")
        analogs = []
        
        # Ищем в листах продаж и аренды
        for sheet_name in ["cian_sale_all", "cian_rent_all"]:
            try:
                # Определяем тип предложения
                offer_type = "sale" if "sale" in sheet_name else "rent"
                
                # ИСПРАВЛЕНО: Используем исправленную функцию
                sheet_offers = _get_offers_from_sheet(sheet_name, lot_uuid, radius_km, offer_type)
                analogs.extend(sheet_offers)
                
                logger.info(f"Найдено {len(sheet_offers)} аналогов в листе {sheet_name}")
                
            except Exception as e:
                logger.error(f"Ошибка при поиске в листе {sheet_name}: {e}")
        
        logger.info(f"Всего найдено {len(analogs)} аналогов для лота {lot_uuid}")
        return analogs
        
    except Exception as e:
        logger.error(f"Ошибка при поиске аналогов для лота {lot_uuid}: {e}")
        return []

def _safe_parse_float(value) -> float:
    """
    МАКСИМАЛЬНО УЛУЧШЕННАЯ версия: обработка всех видов пробелов и символов
    """
    if value is None or value == '':
        return 0.0
    
    # Конвертируем в строку
    value_str = str(value).strip()
    
    # Пустое значение
    if not value_str or value_str.lower() in ['', 'null', 'none', '-']:
        return 0.0
    
    try:
        import re
        import unicodedata
        
        # МАКСИМАЛЬНО АГРЕССИВНАЯ ОЧИСТКА:
        
        # 1. Нормализуем Unicode (превращаем составные символы в простые)
        normalized = unicodedata.normalize('NFKD', value_str)
        
        # 2. Удаляем ВСЕ символы кроме цифр, запятых и точек
        # Это включает:
        # - \xa0 (неразрывный пробел)
        # - \u00A0 (то же самое)  
        # - \u2009 (тонкий пробел)
        # - \u202F (узкий неразрывный пробел)
        # - ₽, м², км и любые другие символы
        clean_value = re.sub(r'[^\d,.]', '', normalized)
        
        # 3. Дополнительная очистка известных проблемных символов
        problem_chars = [
            '\xa0',      # неразрывный пробел
            '\u00A0',    # неразрывный пробел (Unicode)
            '\u2009',    # тонкий пробел
            '\u202F',    # узкий неразрывный пробел
            '\u2007',    # цифровой пробел
            '\u2060',    # символ нулевой ширины
            ' ',         # обычный пробел
        ]
        
        for char in problem_chars:
            clean_value = clean_value.replace(char, '')
        
        # 4. Обработка запятых (русский vs международный формат)
        if ',' in clean_value and '.' in clean_value:
            # Формат: "1,234.56" - запятая тысячи, точка десятичная
            clean_value = clean_value.replace(',', '')
        elif ',' in clean_value:
            # Формат: "131,1" - запятая как десятичный разделитель (русский)
            # Заменяем последнюю запятую на точку
            last_comma = clean_value.rfind(',')
            if last_comma != -1:
                clean_value = clean_value[:last_comma] + '.' + clean_value[last_comma+1:]
        
        # 5. Проверка на пустоту после очистки
        if not clean_value or clean_value == '.':
            return 0.0
            
        # 6. Финальное преобразование
        result = float(clean_value)
        
        # 7. Санитарная проверка результата
        if result < 0:
            logger.warning(f"Получено отрицательное значение {result} из '{value_str}'")
            return 0.0
        
        if result > 1e12:  # Больше триллиона - подозрительно
            logger.warning(f"Получено очень большое значение {result} из '{value_str}'")
        
        # Логируем успешные преобразования для отладки
        if result > 0:
            logger.debug(f"✅ '{value_str}' -> {result:,.0f}")
        
        return result
        
    except (ValueError, TypeError) as e:
        logger.warning(f"❌ Не удалось преобразовать '{value_str}' в число: {e}")
        # Для отладки показываем что именно содержится в строке
        if len(value_str) < 50:
            char_codes = [f"'{c}'({ord(c):04x})" for c in value_str]
            logger.debug(f"Символы в строке: {' '.join(char_codes)}")
        return 0.0


# В файле parser/google_sheets.py


def _parse_numeric_value(value) -> float:
    """Безопасный парсинг числовых значений из таблицы"""
    if not value:
        return 0.0
    
    try:
        # Убираем символы валют и форматирования
        clean_value = str(value).replace('₽', '').replace('км', '').replace('м²', '').replace(',', '').strip()
        return float(clean_value) if clean_value else 0.0
    except:
        return 0.0