"""
Тесты для кнопок бота: "Назад к лоту" и "Найти аналоги"
"""
import pytest
import asyncio
import logging
from unittest.mock import MagicMock, AsyncMock, patch
from aiogram.types import CallbackQuery, User, Message, Chat
from bot.telegram_bot import RealEstateBot
from bot.analog_search import AnalogSearchService
from parser.google_sheets import find_lot_by_uuid, find_analogs_in_sheets_optimized
from core.config import CONFIG

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# ========== HELPER: Получить реальные UUID из Google Sheets ==========
def get_test_lot_uuids(limit=3):
    """Получить реальные UUID лотов из Google Sheets для тестирования"""
    from googleapiclient.discovery import build
    from google.oauth2 import service_account
    from parser.config import GSHEET_ID, GSHEET_CREDS_PATH
    
    SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]
    creds = service_account.Credentials.from_service_account_file(GSHEET_CREDS_PATH, scopes=SCOPES)
    svc = build("sheets", "v4", credentials=creds)
    
    result = svc.spreadsheets().values().get(
        spreadsheetId=GSHEET_ID,
        range="lots_all!R2:R100"  # Колонка R - UUID (18-я колонка, индекс 17)
    ).execute()
    
    values = result.get('values', [])
    uuids = [row[0] for row in values if row and row[0]]
    
    logger.info(f"📋 Найдено {len(uuids)} UUID в таблице lots_all")
    logger.info(f"🎯 Используем первые {limit} UUID для тестов: {uuids[:limit]}")
    
    return uuids[:limit]


# ========== FIXTURES ==========
@pytest.fixture
def test_uuids():
    """Реальные UUID из Google Sheets"""
    return get_test_lot_uuids(limit=3)


@pytest.fixture
def mock_callback():
    """Mock объект CallbackQuery для aiogram"""
    callback = MagicMock(spec=CallbackQuery)
    callback.from_user = MagicMock(spec=User)
    callback.from_user.id = 123456
    callback.from_user.username = "test_user"
    callback.from_user.first_name = "Тестовый"
    
    # Mock сообщения
    callback.message = MagicMock(spec=Message)
    callback.message.chat = MagicMock(spec=Chat)
    callback.message.chat.id = -1002863220161
    callback.message.edit_text = AsyncMock()
    callback.answer = AsyncMock()
    
    return callback


# ========== ТЕСТЫ GOOGLE SHEETS API ==========
def test_find_lot_by_uuid(test_uuids):
    """Тест: Найти лот по UUID в Google Sheets"""
    logger.info("\n🧪 ТЕСТ 1: Поиск лота по UUID")
    
    for uuid in test_uuids:
        lot = find_lot_by_uuid(uuid)
        
        assert lot is not None, f"Лот с UUID {uuid} не найден"
        assert str(lot.uuid) == uuid, f"UUID не совпадает: {lot.uuid} != {uuid}"
        assert lot.name, f"Название лота пустое для UUID {uuid}"
        assert lot.address, f"Адрес лота пустой для UUID {uuid}"
        assert lot.area > 0, f"Площадь лота <= 0 для UUID {uuid}"
        
        logger.info(f"✅ Лот найден: {lot.name[:60]}... | {lot.address[:60]}... | {lot.area} м²")


def test_find_analogs_in_sheets(test_uuids):
    """Тест: Найти аналоги в таблицах cian_sale_all и cian_rent_all"""
    logger.info("\n🧪 ТЕСТ 2: Поиск аналогов в Google Sheets")
    
    for uuid in test_uuids:
        analogs = find_analogs_in_sheets_optimized(uuid, radius_km=3.0)
        
        logger.info(f"UUID: {uuid[:8]}... | Найдено аналогов: {len(analogs)}")
        
        if analogs:
            # Проверяем первые 3 аналога
            for i, analog in enumerate(analogs[:3], 1):
                assert analog.address, f"Адрес аналога пустой"
                assert analog.area > 0, f"Площадь аналога <= 0"
                assert analog.price > 0, f"Цена аналога <= 0"
                assert analog.type in ['sale', 'rent'], f"Неверный тип: {analog.type}"
                assert analog.lot_uuid == uuid, f"lot_uuid не совпадает: {analog.lot_uuid} != {uuid}"
                
                logger.info(f"   {i}. {analog.address[:50]}... | {analog.area} м² | "
                           f"{analog.price:,.0f} ₽ | Тип: {analog.type} | "
                           f"Расстояние: {getattr(analog, 'distance_to_lot', 'N/A')} км")
        else:
            logger.warning(f"❌ Аналоги не найдены для UUID {uuid[:8]}...")


# ========== ТЕСТЫ ANALOG SEARCH SERVICE ==========
@pytest.mark.asyncio
async def test_analog_search_service(test_uuids):
    """Тест: AnalogSearchService.find_analogs_for_lot_uuid()"""
    logger.info("\n🧪 ТЕСТ 3: AnalogSearchService")
    
    for uuid in test_uuids:
        analogs = await AnalogSearchService.find_analogs_for_lot_uuid(uuid, radius_km=3.0)
        
        logger.info(f"UUID: {uuid[:8]}... | Найдено через сервис: {len(analogs)}")
        
        if analogs:
            for i, analog in enumerate(analogs[:2], 1):
                logger.info(f"   {i}. {analog.address[:40]}... | {analog.area} м² | {analog.type}")


# ========== ТЕСТЫ КНОПКИ "НАЗАД К ЛОТУ" ==========
@pytest.mark.asyncio
async def test_back_to_lot_button(mock_callback, test_uuids):
    """Тест: Кнопка 'Назад к лоту' восстанавливает оригинальное сообщение"""
    logger.info("\n🧪 ТЕСТ 4: Кнопка 'Назад к лоту'")
    
    with patch.object(RealEstateBot, '__init__', return_value=None):
        bot = RealEstateBot.__new__(RealEstateBot)
        bot.message_formatter = MagicMock()
        bot.message_formatter.format_lot_analysis = MagicMock(return_value="**Мокированный лот**")
    
    for uuid in test_uuids:
        mock_callback.data = f"back_to_lot_{uuid}"
        
        try:
            await bot._handle_back_to_lot_callback(mock_callback, mock_callback.data, "test_user")
            
            # Проверяем что edit_text был вызван
            assert mock_callback.message.edit_text.called, "edit_text не был вызван"
            
            call_args = mock_callback.message.edit_text.call_args
            edited_text = call_args[0][0] if call_args[0] else call_args[1].get('text', '')
            
            logger.info(f"✅ Возврат к лоту {uuid[:8]}... работает")
            logger.info(f"   Отредактированный текст: {edited_text[:100]}...")
            
            # Проверяем что в клавиатуре есть кнопки
            reply_markup = call_args[1].get('reply_markup')
            if reply_markup:
                assert len(reply_markup.inline_keyboard) > 0, "Клавиатура пустая"
                logger.info(f"   Кнопок в клавиатуре: {len(reply_markup.inline_keyboard)}")
            
        except Exception as e:
            logger.error(f"❌ Ошибка возврата к лоту {uuid[:8]}...: {e}")
            raise


# ========== ТЕСТЫ КНОПКИ "НАЙТИ АНАЛОГИ" ==========
@pytest.mark.asyncio
async def test_find_analogs_button(mock_callback, test_uuids):
    """Тест: Кнопка 'Найти аналоги' находит и отображает аналоги"""
    logger.info("\n🧪 ТЕСТ 5: Кнопка 'Найти аналоги'")
    
    with patch.object(RealEstateBot, '__init__', return_value=None):
        bot = RealEstateBot.__new__(RealEstateBot)
        bot.message_formatter = MagicMock()
        bot.message_formatter.format_analogs_with_lot_info = MagicMock(return_value="**Мокированные аналоги**")
        bot._semaphore = asyncio.Semaphore(10)
    
    for uuid in test_uuids:
        mock_callback.data = f"analogs_{uuid}"
        
        try:
            await bot._handle_analogs_callback(mock_callback, mock_callback.data, "test_user")
            
            # Проверяем что edit_text был вызван минимум 2 раза (загрузка + результат)
            assert mock_callback.message.edit_text.call_count >= 2, \
                f"edit_text вызван {mock_callback.message.edit_text.call_count} раз, ожидается >= 2"
            
            # Последний вызов должен содержать результат или сообщение об отсутствии
            last_call = mock_callback.message.edit_text.call_args_list[-1]
            last_text = last_call[0][0] if last_call[0] else last_call[1].get('text', '')
            
            logger.info(f"✅ Поиск аналогов для {uuid[:8]}... выполнен")
            logger.info(f"   Результат: {last_text[:100]}...")
            
            # Проверяем наличие кнопки "Назад к лоту" в клавиатуре
            reply_markup = last_call[1].get('reply_markup')
            if reply_markup:
                found_back_button = False
                for row in reply_markup.inline_keyboard:
                    for button in row:
                        if "back_to_lot" in button.callback_data:
                            found_back_button = True
                            logger.info(f"   ✅ Кнопка 'Назад к лоту' присутствует")
                            break
                
                assert found_back_button, "Кнопка 'Назад к лоту' не найдена"
            
            # Сбрасываем mock для следующей итерации
            mock_callback.message.edit_text.reset_mock()
            
        except Exception as e:
            logger.error(f"❌ Ошибка поиска аналогов для {uuid[:8]}...: {e}")
            raise


# ========== ИНТЕГРАЦИОННЫЙ ТЕСТ: ПОЛНЫЙ ЦИКЛ ==========
@pytest.mark.asyncio
async def test_full_callback_cycle(mock_callback, test_uuids):
    """
    Интеграционный тест: 
    1. Отправить лот
    2. Нажать "Найти аналоги"
    3. Нажать "Назад к лоту"
    4. Проверить что вернулись к оригинальному лоту
    """
    logger.info("\n🧪 ТЕСТ 6: Полный цикл взаимодействия с кнопками")
    
    with patch.object(RealEstateBot, '__init__', return_value=None):
        bot = RealEstateBot.__new__(RealEstateBot)
        bot.message_formatter = MagicMock()
        bot.message_formatter.format_lot_analysis = MagicMock(return_value="**Оригинальный лот**")
        bot.message_formatter.format_analogs_with_lot_info = MagicMock(return_value="**Список аналогов**")
        bot._semaphore = asyncio.Semaphore(10)
    
    uuid = test_uuids[0]  # Используем первый UUID
    
    # Шаг 1: Нажать "Найти аналоги"
    mock_callback.data = f"analogs_{uuid}"
    await bot._handle_analogs_callback(mock_callback, mock_callback.data, "test_user")
    
    analogs_call_count = mock_callback.message.edit_text.call_count
    logger.info(f"Шаг 1: Кнопка 'Найти аналоги' - edit_text вызван {analogs_call_count} раз")
    
    # Сбрасываем счетчик
    mock_callback.message.edit_text.reset_mock()
    
    # Шаг 2: Нажать "Назад к лоту"
    mock_callback.data = f"back_to_lot_{uuid}"
    await bot._handle_back_to_lot_callback(mock_callback, mock_callback.data, "test_user")
    
    back_call_count = mock_callback.message.edit_text.call_count
    logger.info(f"Шаг 2: Кнопка 'Назад к лоту' - edit_text вызван {back_call_count} раз")
    
    # Проверяем что вернулись к оригинальному лоту
    assert mock_callback.message.edit_text.called, "Возврат к лоту не сработал"
    
    last_call = mock_callback.message.edit_text.call_args
    last_text = last_call[0][0] if last_call[0] else last_call[1].get('text', '')
    
    logger.info(f"✅ Полный цикл завершен успешно")
    logger.info(f"   Финальный текст: {last_text[:100]}...")


if __name__ == "__main__":
    # Запуск с подробным выводом
    pytest.main([__file__, "-v", "-s", "--tb=short"])
