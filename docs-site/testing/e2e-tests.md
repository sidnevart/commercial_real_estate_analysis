# E2E тесты

End-to-end тестирование с реальным Telegram API.

## Обзор

E2E тесты проверяют работу бота через реальный Telegram API, эмулируя действия пользователя.

::: warning Требования
Для E2E тестов нужны:
- Telegram API credentials (api_id, api_hash)
- Тестовый бот (отдельный от production)
- Тестовый Telegram аккаунт
:::

## Настройка

### 1. Получение API credentials

1. Перейдите на [my.telegram.org/apps](https://my.telegram.org/apps)
2. Создайте приложение
3. Скопируйте `api_id` и `api_hash`

### 2. Настройка config.yaml

```yaml
# E2E тестирование
telegram_api_id: YOUR_API_ID
telegram_api_hash: YOUR_API_HASH

# Тестовый бот
test_bot_token: YOUR_TEST_BOT_TOKEN

# Ваш Telegram ID (для тестов)
admin_user_ids:
  - YOUR_TELEGRAM_ID
```

### 3. Установка зависимостей

```bash
pip install telethon pytest-asyncio
```

## Структура E2E тестов

```
tests/
├── e2e/
│   ├── conftest.py           # E2E фикстуры
│   ├── test_market_e2e.py    # Тесты /market
│   ├── test_evaluate_e2e.py  # Тесты /evaluate
│   └── test_admin_e2e.py     # Тесты /admin
```

## Фикстуры

### Telethon клиент

```python
# tests/e2e/conftest.py
import pytest
from telethon import TelegramClient
from telethon.sessions import StringSession

@pytest.fixture(scope="session")
async def telegram_client():
    """Telethon клиент для E2E тестов"""
    api_id = CONFIG.get('telegram_api_id')
    api_hash = CONFIG.get('telegram_api_hash')
    
    client = TelegramClient(
        StringSession(),
        api_id,
        api_hash
    )
    
    await client.start()
    yield client
    await client.disconnect()

@pytest.fixture
async def bot_chat(telegram_client):
    """Чат с тестовым ботом"""
    bot_username = "@YourTestBot"
    entity = await telegram_client.get_entity(bot_username)
    return entity
```

### Helper функции

```python
async def send_and_wait(client, chat, text, timeout=10):
    """Отправить сообщение и дождаться ответа"""
    await client.send_message(chat, text)
    
    async for message in client.iter_messages(chat, limit=1):
        if message.out:
            continue
        return message
    
    return None

async def click_button(client, message, button_text):
    """Нажать inline кнопку"""
    for row in message.reply_markup.rows:
        for button in row.buttons:
            if button_text in button.text:
                await message.click(data=button.data)
                return True
    return False
```

## Примеры тестов

### Тест /market flow

```python
# tests/e2e/test_market_e2e.py
import pytest

@pytest.mark.e2e
@pytest.mark.asyncio
async def test_market_full_flow(telegram_client, bot_chat):
    """E2E тест полного flow /market"""
    
    # 1. Отправляем /market
    response = await send_and_wait(telegram_client, bot_chat, "/market")
    assert "адрес" in response.text.lower()
    
    # 2. Вводим адрес
    response = await send_and_wait(
        telegram_client, bot_chat, 
        "Москва, Тверская улица, 1"
    )
    assert response.reply_markup is not None
    
    # 3. Подтверждаем адрес
    await click_button(telegram_client, response, "Подтвердить")
    await asyncio.sleep(1)
    
    # Получаем следующее сообщение
    async for message in telegram_client.iter_messages(bot_chat, limit=1):
        if not message.out:
            assert "сегмент" in message.text.lower()
            break
    
    # 4. Выбираем сегмент
    await click_button(telegram_client, message, "Офис")
    # ... продолжаем flow
```

### Тест /admin авторизации

```python
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_admin_access(telegram_client, bot_chat):
    """E2E тест доступа к /admin"""
    
    response = await send_and_wait(telegram_client, bot_chat, "/admin")
    
    # Проверяем что получили панель админа
    assert "Панель администратора" in response.text or "нет доступа" in response.text.lower()
```

### Тест отмены

```python
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_cancel_flow(telegram_client, bot_chat):
    """E2E тест отмены операции"""
    
    # Начинаем flow
    await send_and_wait(telegram_client, bot_chat, "/market")
    
    # Отменяем
    response = await send_and_wait(telegram_client, bot_chat, "/cancel")
    
    assert "отмен" in response.text.lower()
```

## Запуск E2E тестов

```bash
# Только E2E тесты
./ci-venv/bin/python3 -m pytest tests/e2e/ -v -m e2e

# С verbose выводом
./ci-venv/bin/python3 -m pytest tests/e2e/ -v -s

# Конкретный тест
./ci-venv/bin/python3 -m pytest tests/e2e/test_market_e2e.py::test_market_full_flow -v
```

## Конфигурация pytest

```ini
# pytest.ini
[pytest]
markers =
    e2e: End-to-end tests (require Telegram API)
    slow: Slow tests

asyncio_mode = auto
```

## Best Practices

::: tip Рекомендации
1. **Изолированный бот** — используйте отдельного бота для E2E тестов
2. **Таймауты** — всегда указывайте таймауты для ожидания ответов
3. **Cleanup** — отменяйте незавершённые flows после тестов
4. **Rate limits** — добавляйте паузы между тестами
5. **CI/CD** — не запускайте E2E в CI без отдельных credentials
:::

::: danger Осторожно
- Не используйте production бота для E2E тестов
- Не коммитьте api_id и api_hash в git
- E2E тесты медленные — запускайте их отдельно
:::

## Мокирование для локальной разработки

Если нет доступа к Telegram API, можно использовать моки:

```python
@pytest.fixture
def mock_telegram_client():
    """Мок Telethon клиента для локальной разработки"""
    client = AsyncMock()
    
    async def mock_send_message(chat, text):
        # Эмулируем ответ бота
        response = MagicMock()
        response.text = "Мок ответ бота"
        response.out = False
        return response
    
    client.send_message = mock_send_message
    return client
```

## Добавление нового E2E теста

### Пошаговая инструкция

#### 1. Определите тестируемый сценарий

Прежде чем писать тест, определите:
- Какой flow тестируем (команда, последовательность действий)
- Ожидаемые ответы бота на каждом шаге
- Какие кнопки/inline-клавиатуры должны появиться
- Условия успеха и неудачи

#### 2. Создайте файл теста

Добавьте новый файл в `tests/e2e/`:

```bash
# Создание файла для нового модуля
touch tests/e2e/test_new_feature_e2e.py
```

#### 3. Базовая структура теста

```python
# tests/e2e/test_new_feature_e2e.py
"""E2E тесты для новой функции"""
import pytest
import asyncio
from tests.e2e.conftest import send_and_wait, click_button, wait_for_response

@pytest.mark.e2e
@pytest.mark.asyncio
class TestNewFeatureE2E:
    """E2E тесты нового функционала"""
    
    async def test_basic_flow(self, telegram_client, bot_entity):
        """Тест базового сценария"""
        # 1. Отправляем команду
        await telegram_client.send_message(bot_entity, "/newcommand")
        
        # 2. Ждём ответа
        response = await wait_for_response(telegram_client, bot_entity, timeout=10)
        
        # 3. Проверяем ответ
        assert response is not None
        assert "ожидаемый текст" in response.text.lower()
    
    async def test_with_buttons(self, telegram_client, bot_entity):
        """Тест с inline кнопками"""
        await telegram_client.send_message(bot_entity, "/newcommand")
        response = await wait_for_response(telegram_client, bot_entity)
        
        # Проверяем наличие кнопок
        assert response.reply_markup is not None
        
        # Нажимаем кнопку
        clicked = await click_button(telegram_client, response, "Кнопка")
        assert clicked
        
        # Ждём следующего ответа
        next_response = await wait_for_response(telegram_client, bot_entity)
        assert "результат" in next_response.text.lower()
    
    async def test_error_handling(self, telegram_client, bot_entity):
        """Тест обработки ошибок"""
        await telegram_client.send_message(bot_entity, "/newcommand")
        await wait_for_response(telegram_client, bot_entity)
        
        # Отправляем некорректные данные
        await telegram_client.send_message(bot_entity, "невалидный ввод")
        
        error_response = await wait_for_response(telegram_client, bot_entity)
        assert "ошибка" in error_response.text.lower() or "повторите" in error_response.text.lower()
    
    async def test_cancel(self, telegram_client, bot_entity):
        """Тест отмены flow"""
        # Начинаем flow
        await telegram_client.send_message(bot_entity, "/newcommand")
        await wait_for_response(telegram_client, bot_entity)
        
        # Отменяем
        await telegram_client.send_message(bot_entity, "/cancel")
        
        response = await wait_for_response(telegram_client, bot_entity)
        assert "отмен" in response.text.lower()
```

#### 4. Добавьте helper-функции если нужно

Если тесту нужна специфическая логика, добавьте её в `conftest.py`:

```python
# tests/e2e/conftest.py

async def fill_form_step_by_step(client, chat, steps: list):
    """Заполнить форму пошагово
    
    Args:
        client: Telethon клиент
        chat: Чат с ботом  
        steps: Список шагов [(input, expected_in_response), ...]
    """
    for user_input, expected in steps:
        await client.send_message(chat, user_input)
        response = await wait_for_response(client, chat)
        
        if expected:
            assert expected.lower() in response.text.lower(), \
                f"Expected '{expected}' in response, got: {response.text}"
    
    return response
```

#### 5. Запустите и отладьте

```bash
# Запуск конкретного теста с подробным выводом
./ci-venv/bin/python3 -m pytest tests/e2e/test_new_feature_e2e.py::TestNewFeatureE2E::test_basic_flow -v -s

# Если тест падает - посмотрите вывод
./ci-venv/bin/python3 -m pytest tests/e2e/test_new_feature_e2e.py -v -s --tb=long
```

### Шаблоны для типичных сценариев

#### Тест многошагового flow

```python
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_multistep_flow(telegram_client, bot_entity):
    """Тест многошагового процесса"""
    steps = [
        ("/command", "введите"),
        ("значение1", "подтвердите"),
        ("да", "результат"),
    ]
    
    for user_input, expected_keyword in steps:
        await telegram_client.send_message(bot_entity, user_input)
        response = await wait_for_response(telegram_client, bot_entity, timeout=15)
        
        assert expected_keyword.lower() in response.text.lower(), \
            f"Step '{user_input}': expected '{expected_keyword}' in '{response.text}'"
```

#### Тест с файлами

```python
@pytest.mark.e2e
@pytest.mark.asyncio  
async def test_file_upload(telegram_client, bot_entity):
    """Тест загрузки файла"""
    # Отправляем команду
    await telegram_client.send_message(bot_entity, "/upload")
    await wait_for_response(telegram_client, bot_entity)
    
    # Отправляем файл
    await telegram_client.send_file(
        bot_entity,
        'tests/fixtures/test_file.csv',
        caption='Тестовый файл'
    )
    
    response = await wait_for_response(telegram_client, bot_entity, timeout=30)
    assert "успешно" in response.text.lower() or "обработан" in response.text.lower()
```

#### Тест проверки прав доступа

```python
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_admin_only_command(telegram_client, bot_entity):
    """Тест команды только для админов"""
    await telegram_client.send_message(bot_entity, "/admin_command")
    
    response = await wait_for_response(telegram_client, bot_entity)
    
    # Проверяем что либо доступ есть, либо корректно отказано
    has_access = "панель" in response.text.lower() or "управление" in response.text.lower()
    no_access = "нет доступа" in response.text.lower() or "недоступно" in response.text.lower()
    
    assert has_access or no_access, f"Unexpected response: {response.text}"
```

### Checklist перед коммитом E2E теста

- [ ] Тест имеет маркер `@pytest.mark.e2e`
- [ ] Тест имеет маркер `@pytest.mark.asyncio`
- [ ] Есть таймауты на все ожидания ответов
- [ ] Тест изолирован (cleanup после себя)
- [ ] Assertions информативны (указана причина падения)
- [ ] Нет хардкода credentials
- [ ] Тест работает локально перед пушем
