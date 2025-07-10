from __future__ import annotations
import logging
from datetime import datetime  # ДОБАВЛЕНО: импорт datetime
from typing import Any, List, Dict, Optional
from googleapiclient.discovery import build
from google.oauth2 import service_account
from core.models import Lot, Offer
from core.config import CONFIG
from .config import GSHEET_ID, GSHEET_CREDS_PATH
# В начале файла parser/google_sheets.py добавляем:
from uuid import UUID

logger = logging.getLogger(__name__)

SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]

_creds = service_account.Credentials.from_service_account_file(GSHEET_CREDS_PATH, scopes=SCOPES)
_svc = build("sheets", "v4", credentials=_creds)


def _append(range_: str, values: List[List]):
    """Добавить данные в таблицу с логированием."""
    if not values:
        logger.warning(f"Пытаемся добавить пустой список в {range_}")
        return
    
    try:
        logger.info(f"Добавление {len(values)} строк в диапазон {range_}")
        response = _svc.spreadsheets().values().append(
            spreadsheetId=GSHEET_ID,
            range=range_, 
            valueInputOption="USER_ENTERED", 
            body={"values": values}
        ).execute()
        logger.info(f"Результат добавления: {response.get('updates').get('updatedCells')} ячеек обновлено")
        return response
    except Exception as e:
        logger.error(f"Ошибка при добавлении данных в {range_}: {e}", exc_info=True)
        raise


# НАЙТИ И ЗАМЕНИТЬ эту функцию (она где-то есть в коде):
def _get_offers_from_sheet(sheet_name: str, lot_uuid: str, radius_km: float, offer_type: str) -> List[Offer]:
    """
    ОКОНЧАТЕЛЬНО ИСПРАВЛЕННАЯ версия с правильными параметрами Offer
    """
    try:
        logger.info(f"🔍 Ищем аналоги в таблице {sheet_name} для лота {lot_uuid}")
        
        # Читаем данные из таблицы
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
        
        # Фиксированные индексы столбцов
        uuid_idx = 8          # I - UUID лота
        address_idx = 1       # B - Адрес  
        district_idx = 2      # C - Район
        area_idx = 3          # D - Площадь, м²
        price_per_sqm_idx = 4 # E - Цена за м²
        total_price_idx = 5   # F - Общая стоимость, ₽
        distance_idx = 6      # G - Расстояние, км
        url_idx = 7           # H - Ссылка
        offer_id_idx = 9      # J - ID объявления
        
        matching_rows = 0
        for i, row in enumerate(values[1:], 1):
            try:
                # Проверяем что это данные для нужного лота
                if len(row) <= uuid_idx:
                    continue
                    
                row_uuid = str(row[uuid_idx]).strip()
                target_uuid = str(lot_uuid).strip()
                
                if row_uuid != target_uuid:
                    continue
                
                matching_rows += 1
                logger.info(f"Найдена подходящая строка {i} для UUID {lot_uuid}")
                
                # Извлекаем данные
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
                
                # ИСПРАВЛЕНО: Создаем объект Offer с lot_uuid как ИМЕНОВАННЫМ параметром
                offer = Offer(
                    id=row[offer_id_idx] if len(row) > offer_id_idx else f"sheet_{i}",
                    address=row[address_idx] if len(row) > address_idx else "",
                    area=area,
                    price=total_price,
                    url=row[url_idx] if len(row) > url_idx else "",
                    type=offer_type,
                    lot_uuid=lot_uuid  # КЛЮЧЕВОЕ ИСПРАВЛЕНИЕ: именованный параметр
                )
                
                # Добавляем дополнительные атрибуты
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
    """
    ИСПРАВЛЕНО: Быстрый поиск аналогов в Google Sheets с правильным парсингом цен
    """
    logger.info(f"🔍 Поиск аналогов для лота {lot_uuid} в радиусе {radius_km} км")
    
    try:
        analogs = []
        
        # Ищем в таблице продаж
        sale_offers = _get_offers_from_sheet("cian_sale_all", lot_uuid, radius_km, "sale")
        analogs.extend(sale_offers)
        
        # Ищем в таблице аренды  
        rent_offers = _get_offers_from_sheet("cian_rent_all", lot_uuid, radius_km, "rent")
        analogs.extend(rent_offers)
        
        logger.info(f"✅ Найдено {len(analogs)} аналогов ({len(sale_offers)} продажа, {len(rent_offers)} аренда)")
        return analogs
        
    except Exception as e:
        logger.error(f"❌ Ошибка поиска аналогов в таблицах: {e}")
        return []





def find_analogs_by_address_in_sheets(address: str, radius_km: float = 3.0) -> List[Offer]:
    """
    ОБНОВЛЕНО: Поиск аналогов по адресу в таблицах с правильным парсингом цен
    """
    logger.info(f"🔍 Поиск аналогов по адресу '{address}' в радиусе {radius_km} км")
    
    try:
        analogs = []
        
        # Ищем в обеих таблицах
        for sheet_name, offer_type in [("cian_sale_all", "sale"), ("cian_rent_all", "rent")]:
            sheet_offers = _get_offers_by_address_from_sheet(sheet_name, address, radius_km, offer_type)
            analogs.extend(sheet_offers)
        
        logger.info(f"✅ Найдено {len(analogs)} аналогов по адресу")
        return analogs
        
    except Exception as e:
        logger.error(f"❌ Ошибка поиска аналогов по адресу: {e}")
        return []
        
def _format_cells(sheet_id, start_row, end_row, column, condition, color):
    """Apply conditional formatting with better zero handling."""
    parts = condition.split(' ', 1)
    condition_type = parts[0]
    condition_value = parts[1] if len(parts) > 1 else None
    
    # Специальная обработка для капитализации - исключаем нулевые значения
    if column == 11 and condition_type == "NUMBER_GREATER_THAN_EQ":
        # Используем CUSTOM_FORMULA для исключения нулей
        column_letter = chr(65 + column)  # L для колонки 11
        formula = f"=AND({column_letter}{start_row + 1}>={condition_value},{column_letter}{start_row + 1}>0)"
        
        rule = {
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
        
        logger.info(f"Applying special formatting for capitalization column with formula: {formula}")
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
    
    # Добавляем значение только если оно есть
    if condition_value:
        try:
            # Пытаемся преобразовать в число
            num_value = float(condition_value)
            
            # Для целых чисел убираем десятичную часть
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
        
        # Попробуем альтернативный подход с CUSTOM_FORMULA
        if condition_value and api_condition_type in ["NUMBER_GREATER_THAN_EQ", "NUMBER_EQ"]:
            try:
                logger.info(f"Пробуем альтернативный подход для {api_condition_type}")
                
                # Создаем новое правило с CUSTOM_FORMULA  
                column_letter = chr(65 + column)
                
                if api_condition_type == "NUMBER_GREATER_THAN_EQ":
                    formula = f"=AND({column_letter}{start_row + 1}>={condition_value},{column_letter}{start_row + 1}<>0)"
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

# public API ------------------------------------------------------
def push_lots(lots: List[Lot], sheet_name: str = "lots_all"):
    """Добавляет лоты в таблицу без перезаписи существующих данных."""
    logger.info(f"Начинаем выгрузку {len(lots)} лотов в Google Sheets на лист {sheet_name}")
    
    if not lots:
        logger.warning("Список лотов пуст, выгрузка не выполнена")
        return
    
    try:
        # Конвертируем лоты в строки для таблицы
        rows = []
        seen_lots = set()
        for i, lot in enumerate(lots, 1):
            classification = getattr(lot, 'classification', None)
            lot_signature = (lot.address.strip().lower(), round(lot.area, 2))
            if lot_signature in seen_lots:
                logging.info(f"Пропуск дубликата лота: {lot.name} ({lot.address}, {lot.area} м²)")
                continue
            seen_lots.add(lot_signature)
            row = [
                i,  # Порядковый номер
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
                getattr(lot, 'capitalization_percent', 0),
                getattr(lot, 'monthly_gap', 0),
                getattr(lot, 'annual_yield_percent', 0),
                lot.auction_type,
                lot.notice_number,
                lot.auction_url,
                str(lot.uuid),
                getattr(classification, 'size_category', '') if classification else '',
                'Да' if (classification and classification.has_basement) else 'Нет',
                'Да' if (classification and classification.is_top_floor) else 'Нет',
                getattr(lot, 'sale_offers_count', 0),
                getattr(lot, 'rent_offers_count', 0),
                getattr(lot, 'filtered_sale_offers_count', 0),
                getattr(lot, 'filtered_rent_offers_count', 0),
                getattr(lot, 'plus_rental', 0),  # Плюсик за аренду (1 или 0)
                getattr(lot, 'plus_sale', 0),    # Плюсик за продажу (1 или 0)
                getattr(lot, 'plus_count', 0),   # Общее количество плюсиков
                getattr(lot, 'status', 'unknown')  # Статус лота
            ]
            rows.append(row)
        
        # Отправляем данные в Google Sheets
        _append(sheet_name, rows)
        logger.info(f"Успешно добавлено {len(rows)} лотов в таблицу {sheet_name}")
        
        # Применяем условное форматирование после добавления данных
        try:
            # Получаем информацию о листе для форматирования
            sheets_metadata = _svc.spreadsheets().get(spreadsheetId=GSHEET_ID).execute()
            sheet_id = None
            
            for sheet in sheets_metadata['sheets']:
                if sheet['properties']['title'] == sheet_name:
                    sheet_id = sheet['properties']['sheetId']
                    break
            
            if sheet_id is not None:
                # Определяем диапазон строк для форматирования
                start_row = 1  # Начинаем со второй строки (индекс 1)
                last_row = start_row + len(rows)
                
                # Форматирование для капитализации в % (колонка L, индекс 11)
                # ТОЛЬКО для значений >= 15%
                _format_cells(
                    sheet_id=sheet_id,
                    start_row=start_row,
                    end_row=last_row,
                    column=11,  # Колонка L (капитализация, %)
                    condition="NUMBER_GREATER_THAN_EQ 10",  # Изменено с 15 на 10
                    color={"red": 0.7176, "green": 0.8823, "blue": 0.7176}  # Светло-зеленый
                )
                
                # Форматирование для доходности (колонка N, индекс 13)
                # Окрашиваем зеленым доходность >= 8%
                _format_cells(
                    sheet_id=sheet_id,
                    start_row=start_row,
                    end_row=last_row,
                    column=13,  # Колонка N (доходность, %)
                    condition="NUMBER_GREATER_THAN_EQ 8",  # >= 8%
                    color={"red": 0.7176, "green": 0.8823, "blue": 0.7176}  # Светло-зеленый
                )
                logger.info("Добавлено форматирование доходности (>= 8%)")
                
                # Форматирование для плюсиков за аренду (колонка Z, индекс 25)
                _format_cells(
                    sheet_id=sheet_id,
                    start_row=start_row,
                    end_row=last_row,
                    column=25,  # Колонка Z (плюсик за аренду)
                    condition="NUMBER_EQ 1",  # = 1
                    color={"red": 0.5647, "green": 0.9333, "blue": 0.5647}  # Зеленый
                )
                
                # Форматирование для плюсиков за продажу (колонка AA, индекс 26)
                _format_cells(
                    sheet_id=sheet_id,
                    start_row=start_row,
                    end_row=last_row,
                    column=26,  # Колонка AA (плюсик за продажу)
                    condition="NUMBER_EQ 1",  # = 1
                    color={"red": 0.5647, "green": 0.9333, "blue": 0.5647}  # Зеленый
                )
                
                # Форматирование для общего количества плюсиков (колонка AB, индекс 27)
                # Градиент: 3 плюса - темно-зеленый, 2 - зеленый, 1 - светло-зеленый
                _format_cells(
                    sheet_id=sheet_id,
                    start_row=start_row,
                    end_row=last_row,
                    column=27,  # Колонка AB (общее количество плюсиков)
                    condition="NUMBER_EQ 3",  # = 3
                    color={"red": 0.2745, "green": 0.7412, "blue": 0.2745}  # Темно-зеленый
                )
                
                _format_cells(
                    sheet_id=sheet_id,
                    start_row=start_row,
                    end_row=last_row,
                    column=27,  # Колонка AB
                    condition="NUMBER_EQ 2",  # = 2
                    color={"red": 0.5647, "green": 0.9333, "blue": 0.5647}  # Зеленый
                )
                
                _format_cells(
                    sheet_id=sheet_id,
                    start_row=start_row,
                    end_row=last_row,
                    column=27,  # Колонка AB
                    condition="NUMBER_EQ 1",  # = 1
                    color={"red": 0.7176, "green": 0.8823, "blue": 0.7176}  # Светло-зеленый
                )
                
                logger.info("Добавлено форматирование плюсиков")
                
            else:
                logger.warning(f"Не удалось найти лист {sheet_name} для форматирования")
                
        except Exception as e:
            logger.error(f"Ошибка при применении форматирования: {e}")
            # Не прерываем выполнение из-за ошибок форматирования
        
    except Exception as e:
        logger.error(f"Ошибка при выгрузке лотов в Google Sheets: {e}")
        raise

def _format_cells(sheet_id, start_row, end_row, column, condition, color):
    """Apply conditional formatting to a range of cells with improved handling."""
    # Соответствие пользовательских условий и API-констант
    condition_mapping = {
        "NUMBER_LESS_THAN_OR_EQUAL": "NUMBER_LESS_THAN_EQ",
        "NUMBER_GREATER_THAN_OR_EQUAL": "NUMBER_GREATER_THAN_EQ",
        "NUMBER_LESS": "NUMBER_LESS",
        "NUMBER_GREATER": "NUMBER_GREATER",
        "NUMBER_EQUAL": "NUMBER_EQ",
        "NUMBER_EQ": "NUMBER_EQ",
        "NUMBER_GREATER_THAN_EQ": "NUMBER_GREATER_THAN_EQ"
    }
    
    # Парсим условие и значение из строки
    parts = condition.split(' ', 1)
    condition_type = parts[0]
    condition_value = parts[1] if len(parts) > 1 else None
    
    # Проверяем, нужно ли преобразовать условие в API-совместимый формат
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
    
    # Добавляем значение только если оно есть
    if condition_value:
        try:
            # Пытаемся преобразовать в число
            num_value = float(condition_value)
            
            # Для целых чисел убираем десятичную часть
            if num_value.is_integer():
                formatted_value = str(int(num_value))  # "15" вместо "15.0"
            else:
                formatted_value = str(num_value)  # "15.5" остается как есть
                
            rule["booleanRule"]["condition"]["values"] = [{"userEnteredValue": formatted_value}]
            logger.debug(f"Использовано числовое значение: {formatted_value}")
            
        except ValueError:
            # Если не число, сохраняем как строку
            rule["booleanRule"]["condition"]["values"] = [{"userEnteredValue": condition_value}]
            logger.debug(f"Использовано строковое значение: {condition_value}")
    
    request = {"addConditionalFormatRule": {"rule": rule, "index": 0}}
    body = {"requests": [request]}
    
    try:
        _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
        logger.debug(f"Успешно применено форматирование для колонки {column}")
    except Exception as e:
        logger.error(f"Ошибка при применении форматирования для колонки {column}: {e}")
        
        # Попробуем альтернативный подход с CUSTOM_FORMULA
        if condition_value and api_condition_type in ["NUMBER_GREATER_THAN_EQ", "NUMBER_EQ"]:
            try:
                logger.info(f"Пробуем альтернативный подход для {api_condition_type}")
                
                # Создаем новое правило с CUSTOM_FORMULA
                column_letter = chr(65 + column)  # A=0, B=1, etc.
                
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



def _format_cells(sheet_id, start_row, end_row, column, condition, color):
    """Apply conditional formatting to a range of cells with improved handling."""
    # Соответствие пользовательских условий и API-констант
    condition_mapping = {
        "NUMBER_LESS_THAN_OR_EQUAL": "NUMBER_LESS_THAN_EQ",
        "NUMBER_GREATER_THAN_OR_EQUAL": "NUMBER_GREATER_THAN_EQ",
        "NUMBER_LESS": "NUMBER_LESS",
        "NUMBER_GREATER": "NUMBER_GREATER",
        "NUMBER_EQUAL": "NUMBER_EQ",
        "NUMBER_EQ": "NUMBER_EQ",
        "NUMBER_GREATER_THAN_EQ": "NUMBER_GREATER_THAN_EQ"
    }
    
    # Парсим условие и значение из строки
    parts = condition.split(' ', 1)
    condition_type = parts[0]
    condition_value = parts[1] if len(parts) > 1 else None
    
    # Проверяем, нужно ли преобразовать условие в API-совместимый формат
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
    
    # Добавляем значение только если оно есть
    if condition_value:
        try:
            # Пытаемся преобразовать в число
            num_value = float(condition_value)
            
            # Для целых чисел убираем десятичную часть
            if num_value.is_integer():
                formatted_value = str(int(num_value))  # "15" вместо "15.0"
            else:
                formatted_value = str(num_value)  # "15.5" остается как есть
                
            rule["booleanRule"]["condition"]["values"] = [{"userEnteredValue": formatted_value}]
            logger.debug(f"Использовано числовое значение: {formatted_value}")
            
        except ValueError:
            # Если не число, сохраняем как строку
            rule["booleanRule"]["condition"]["values"] = [{"userEnteredValue": condition_value}]
            logger.debug(f"Использовано строковое значение: {condition_value}")
    
    request = {"addConditionalFormatRule": {"rule": rule, "index": 0}}
    body = {"requests": [request]}
    
    try:
        _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=body).execute()
        logger.debug(f"Успешно применено форматирование для колонки {column}")
    except Exception as e:
        logger.error(f"Ошибка при применении форматирования для колонки {column}: {e}")
        
        # Попробуем альтернативный подход с CUSTOM_FORMULA
        if condition_value and api_condition_type in ["NUMBER_GREATER_THAN_EQ", "NUMBER_EQ"]:
            try:
                logger.info(f"Пробуем альтернативный подход для {api_condition_type}")
                
                # Создаем новое правило с CUSTOM_FORMULA
                column_letter = chr(65 + column)  # A=0, B=1, etc.
                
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

def push_offers(sheet_name: str, offers: List[Offer]):
    """Добавляет объявления в таблицу без перезаписи существующих данных."""
    logger.info(f"📝 ДИАГНОСТИКА push_offers для {sheet_name}:")
    logger.info(f"   Получено объявлений: {len(offers)}")
    
    # Проверяем UUID в каждом объявлении
    for i, offer in enumerate(offers[:3]):
        logger.info(f"   Объявление {i+1}: ID={offer.id}, UUID={getattr(offer, 'lot_uuid', 'НЕТ')}")
    
    if not offers:
        logger.warning(f"❌ Пустой список объявлений для листа {sheet_name}")
        return
    
    try:
        # Фильтрация объявлений с некорректными данными
        valid_offers = [offer for offer in offers if offer.price > 0 and offer.area > 0]
        
        if len(valid_offers) < len(offers):
            logger.warning(f"Отфильтровано {len(offers) - len(valid_offers)} объявлений с некорректными данными")
        
        if not valid_offers:
            logger.warning(f"Нет корректных объявлений для добавления на лист {sheet_name}")
            return
        
        # Проверка существования листа
        sheets_metadata = _svc.spreadsheets().get(spreadsheetId=GSHEET_ID).execute()
        sheet_exists = any(sheet['properties']['title'] == sheet_name for sheet in sheets_metadata['sheets'])
        
        # Заголовки таблицы
        headers = [
            "№", "Адрес", "Район", "Площадь, м²", "Цена за м²", 
            "Общая стоимость, ₽", "Расстояние, км", "Ссылка", "UUID лота", "ID объявления"
        ]
        
        if not sheet_exists:
            # Если лист не существует, создаем его и добавляем заголовки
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
            _append(sheet_name, [headers])
        
        # Запрашиваем существующие данные для проверки на дубликаты
        existing_data = _svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range=f"{sheet_name}!J2:J100000"  # Колонка с ID объявления
        ).execute()
        
        existing_ids = set()
        if 'values' in existing_data:
            for row in existing_data.get('values', []):
                if row and row[0]:
                    existing_ids.add(str(row[0]))
        
        # Фильтруем объявления, оставляя только новые
        new_offers = [offer for offer in valid_offers if str(offer.id) not in existing_ids]
        
        if not new_offers:
            logger.info(f"Все объявления уже существуют на листе {sheet_name}, добавление не требуется")
            return
            
        logger.info(f"Добавление {len(new_offers)} новых объявлений из {len(valid_offers)} предоставленных")
        
        # Получаем текущий размер таблицы для определения номеров строк
        range_data = _svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range=f"{sheet_name}!A:A"
        ).execute()
        
        next_row_number = len(range_data.get('values', [])) + 1 if 'values' in range_data else 2
        
        # Подготавливаем данные объявлений
        rows = []
        for i, offer in enumerate(new_offers, start=1):
            # Вычисление цены за квадратный метр
            price_per_sqm = offer.price / offer.area if offer.area > 0 else 0
            logger.info(f"📍 Сохраняем адрес объявления {offer.id} [{i}/{len(new_offers)}]: '{offer.address}'")
            
            # Убедимся, что у объявления есть атрибут district
            if not hasattr(offer, 'district') or not offer.district:
                # Импортируем функцию calculate_district из parser.main
                from parser.main import calculate_district
                offer.district = calculate_district(offer.address)
                logger.info(f"Вычислен район для объявления {offer.id}: {offer.district}")
            
            row = [
                next_row_number + i - 1,  # № с учетом смещения
                offer.address,  # Адрес
                getattr(offer, 'district', ''),  # Район
                offer.area,  # Площадь, м²
                round(price_per_sqm),  # Цена за м²
                offer.price,  # Общая стоимость, ₽
                round(getattr(offer, 'distance_to_lot', 0), 1),  # Расстояние, км
                offer.url,  # Ссылка
                str(offer.lot_uuid),  # UUID лота
                str(offer.id)  # ID объявления
            ]
            rows.append(row)
        
        # Добавляем данные в конец таблицы
        _append(sheet_name, rows)
        logger.info(f"Добавлено {len(rows)} объявлений на лист {sheet_name}")
        
        # Форматирование таблицы
        try:
            # Получаем ID листа
            sheet_id = next((sheet['properties']['sheetId'] for sheet in sheets_metadata['sheets'] 
                          if sheet['properties']['title'] == sheet_name), None)
            
            if sheet_id:
                # Автоподбор ширины колонок
                auto_resize_request = {
                    "requests": [{
                        "autoResizeDimensions": {
                            "dimensions": {
                                "sheetId": sheet_id,
                                "dimension": "COLUMNS",
                                "startIndex": 0,
                                "endIndex": len(headers)
                            }
                        }
                    }]
                }
                _svc.spreadsheets().batchUpdate(spreadsheetId=GSHEET_ID, body=auto_resize_request).execute()
                logger.info("Применен автоподбор ширины колонок")
        except Exception as e:
            logger.error(f"Ошибка при применении форматирования таблицы: {e}")
    
    except Exception as e:
        logger.error(f"Общая ошибка при добавлении объявлений в Google Sheets: {e}", exc_info=True)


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
        "ГАП (рыночный), ₽/мес", "Доходность (рыночная), %", "Аукцион", "Документ", 
        "URL аукциона", "UUID (technical)", "Категория размера", "Наличие подвала", "Верхний этаж",
        "Найдено предл. продажи", "Найдено предл. аренды",
        "Отфильтровано предл. продажи", "Отфильтровано предл. аренды",
        "Плюсик за аренду", "Плюсик за продажу", "Всего плюсиков", "Статус"   # Новые колонки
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

def find_lot_by_uuid(uuid: str) -> Optional[Lot]:
    """Поиск лота по UUID в Google Sheets с полным парсингом метрик"""
    try:
        result = _svc.spreadsheets().values().get(
            spreadsheetId=GSHEET_ID,
            range="lots_all!A2:AC1000"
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
                    district=row[3] if len(row) > 3 else ""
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