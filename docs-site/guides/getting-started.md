# Быстрый старт

Это руководство поможет вам запустить проект за 5 минут.

## Требования

- Python 3.10+ (рекомендуется 3.11)
- Node.js 18+ (для документации)
- Git

## Установка

### 1. Клонирование репозитория

```bash
git clone https://github.com/yourusername/commercial_real_estate.git
cd commercial_real_estate_analysis
```

### 2. Создание виртуального окружения

```bash
python3 -m venv ci-venv
source ci-venv/bin/activate  # Linux/macOS
# или
ci-venv\Scripts\activate     # Windows
```

### 3. Установка зависимостей

```bash
pip install -r requirements.txt
```

### 4. Конфигурация

```bash
# Копируем пример конфига
cp config.yaml.example config.yaml

# Копируем пример .env
cp .env.example .env

# Редактируем config.yaml и .env
```

::: warning Важно
Не коммитьте `config.yaml` и `.env` в git — они содержат секреты!
:::

### 5. Получение токенов

1. **Telegram Bot Token:** Создайте бота через [@BotFather](https://t.me/BotFather)
2. **Yandex Geocoder API:** Получите на [developer.tech.yandex.ru](https://developer.tech.yandex.ru/)
3. **Google Sheets API:** Создайте Service Account в [Google Cloud Console](https://console.cloud.google.com/)

## Запуск

### Локальный режим (приватный чат)

```bash
python run_bot_local.py
```

Бот запустится в тестовом режиме и будет отвечать только вам в приватном чате.

### Production режим

```bash
python run_bot.py
```

### Запуск тестов

```bash
# Все тесты
./ci-venv/bin/python3 -m pytest tests/ --ignore=tests/test_main_v2_e2e.py -v

# Только handlers
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py -v

# С покрытием
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py --cov=bot/handlers

# E2E тесты (требуют Telegram API credentials)
./ci-venv/bin/python3 -m pytest tests/e2e/ -v -m e2e
```

::: tip E2E тесты
E2E тесты требуют настроенные `telegram_api_id` и `telegram_api_hash` в config.yaml.
Подробнее см. [E2E тесты](/testing/e2e-tests).
:::

## Запуск документации

Интерактивная документация работает на VitePress.

### Установка зависимостей документации

```bash
cd docs-site
npm install
```

### Запуск в dev режиме

```bash
cd docs-site
npm run docs:dev
```

Документация будет доступна по адресу [http://localhost:5173](http://localhost:5173).

### Сборка для production

```bash
cd docs-site
npm run docs:build

# Предпросмотр собранной версии
npm run docs:preview
```

## Следующие шаги

- [Структура проекта](/guides/project-structure) — изучите организацию кода
- [Конфигурация](/guides/configuration) — настройте параметры
- [Тестирование](/testing/overview) — узнайте про тесты
- [E2E тестирование](/testing/e2e-tests) — тесты с реальным Telegram API
