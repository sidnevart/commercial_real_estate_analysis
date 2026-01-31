# Запуск проекта

Полное руководство по запуску всех компонентов проекта.

## Бот

### Локальный режим (разработка)

```bash
# Активируем venv
source ci-venv/bin/activate

# Запуск в режиме private chat
python run_bot_local.py
```

Бот работает только в приватном чате с владельцем.

### Production режим

```bash
python run_bot.py
```

### Docker

```bash
# Сборка образа
docker build -t cre-bot .

# Запуск
docker run -d \
  --name cre-bot \
  -v $(pwd)/config.yaml:/app/config.yaml \
  -v $(pwd)/google-auth:/app/google-auth \
  cre-bot

# Логи
docker logs -f cre-bot
```

### Docker Compose

```bash
docker-compose up -d
```

## Парсер

```bash
# Разовый запуск
python run_parser.py

# По расписанию (через scheduler)
python -m parser.scheduler_v2
```

## Тесты

### Unit и Handler тесты

```bash
# Все тесты
./ci-venv/bin/python3 -m pytest tests/ --ignore=tests/e2e --ignore=tests/test_main_v2_e2e.py -v

# Handler тесты
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py -v

# С покрытием
./ci-venv/bin/python3 -m pytest tests/test_handlers_*.py \
    --cov=bot/handlers \
    --cov-report=term-missing \
    --cov-report=html

# HTML отчёт откроется в ./htmlcov/index.html
```

### E2E тесты

::: warning Требования
E2E тесты требуют:
1. Настроенные `telegram_api_id` и `telegram_api_hash` в config.yaml
2. Тестовый бот (отдельный от production)
3. Ваш Telegram ID в `admin_user_ids`
:::

```bash
# Все E2E тесты
./ci-venv/bin/python3 -m pytest tests/e2e/ -v -m e2e

# С подробным выводом
./ci-venv/bin/python3 -m pytest tests/e2e/ -v -s

# Конкретный файл
./ci-venv/bin/python3 -m pytest tests/e2e/test_market_e2e.py -v
```

### Полезные флаги pytest

| Флаг | Описание |
|------|----------|
| `-v` | Подробный вывод |
| `-s` | Показывать print() |
| `--tb=short` | Короткий traceback |
| `--tb=long` | Полный traceback |
| `-x` | Остановиться на первой ошибке |
| `--lf` | Запустить только упавшие |
| `-k "keyword"` | Фильтр по имени теста |

## Документация

### Dev режим (hot reload)

```bash
cd docs-site
npm install  # первый раз
npm run docs:dev
```

Открывается на [http://localhost:5173](http://localhost:5173)

### Production сборка

```bash
cd docs-site
npm run docs:build
```

Статика генерируется в `docs-site/.vitepress/dist/`

### Предпросмотр сборки

```bash
cd docs-site
npm run docs:preview
```

## Переменные окружения

### Минимальная конфигурация

```yaml
# config.yaml
telegram_token: "YOUR_BOT_TOKEN"
admin_user_ids:
  - YOUR_TELEGRAM_ID

yandex_geocoder_key: "YOUR_KEY"
```

### Для E2E тестов

```yaml
# Добавить в config.yaml
telegram_api_id: 123456
telegram_api_hash: "your_api_hash"
test_bot_token: "TEST_BOT_TOKEN"
```

## Troubleshooting

### Бот не отвечает

1. Проверьте токен в config.yaml
2. Проверьте что бот запущен: `ps aux | grep python`
3. Проверьте логи: `cat logs/bot.log`

### Тесты падают

```bash
# Проверить что venv активирован
which python3

# Установить зависимости заново
pip install -r requirements.txt

# Запустить с подробным traceback
./ci-venv/bin/python3 -m pytest tests/ -v --tb=long
```

### Документация не загружается

```bash
cd docs-site

# Пересоздать node_modules
rm -rf node_modules
npm install

# Проверить версию Node
node --version  # должна быть 18+

# Запустить
npm run docs:dev
```

### Порт занят

```bash
# Найти процесс на порту
lsof -i :5173

# Убить процесс
kill -9 <PID>

# Или документация автоматически выберет другой порт
```
