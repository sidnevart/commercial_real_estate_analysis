# Установка

Подробная инструкция по установке проекта.

## Системные требования

| Компонент | Минимум | Рекомендуется |
|-----------|---------|---------------|
| Python | 3.10 | 3.11+ |
| Node.js | 18 | 20+ |
| RAM | 2 GB | 4 GB |
| Disk | 1 GB | 5 GB |

## Установка Python

### macOS

```bash
# Homebrew
brew install python@3.11

# Проверка
python3 --version
```

### Ubuntu/Debian

```bash
sudo apt update
sudo apt install python3.11 python3.11-venv python3-pip
```

### Windows

Скачайте с [python.org](https://www.python.org/downloads/)

## Клонирование проекта

```bash
git clone https://github.com/yourusername/commercial_real_estate.git
cd commercial_real_estate_analysis
```

## Виртуальное окружение

### Создание

```bash
python3 -m venv ci-venv
```

### Активация

```bash
# Linux/macOS
source ci-venv/bin/activate

# Windows
ci-venv\Scripts\activate
```

### Проверка

```bash
which python
# Должно показать путь внутри ci-venv
```

## Установка зависимостей

### Основные

```bash
pip install -r requirements.txt
```

### Для разработки

```bash
pip install pytest pytest-asyncio pytest-cov black isort mypy
```

### Для документации

```bash
cd docs-site
npm install
```

## Chrome/Chromedriver

Для парсера нужен Chrome:

### macOS

```bash
brew install --cask google-chrome
brew install chromedriver
```

### Ubuntu

```bash
wget https://dl.google.com/linux/direct/google-chrome-stable_current_amd64.deb
sudo dpkg -i google-chrome-stable_current_amd64.deb
```

## Конфигурация

### 1. Создать config.yaml

```bash
cp config.yaml.example config.yaml
```

### 2. Заполнить токены

```yaml
telegram_bot_token: YOUR_BOT_TOKEN
test_bot_token: YOUR_TEST_BOT_TOKEN
admin_user_ids:
  - YOUR_TELEGRAM_ID
```

### 3. Создать .env

```bash
cp .env.example .env
```

```bash
TELEGRAM_BOT_TOKEN=YOUR_BOT_TOKEN
YANDEX_GEOCODER_API_KEY=YOUR_KEY
```

## Google Sheets API (опционально)

Если нужна интеграция с Google Sheets:

1. Создайте проект в [Google Cloud Console](https://console.cloud.google.com/)
2. Включите Google Sheets API
3. Создайте Service Account
4. Скачайте JSON ключ
5. Положите в `google-auth/sa_gsheet.json`

## Проверка установки

### Тесты

```bash
./ci-venv/bin/python3 -m pytest tests/test_feature_flags.py -v
```

### Бот

```bash
python run_bot_local.py
```

### Документация

```bash
cd docs-site
npm run docs:dev
```

## Troubleshooting

### "externally-managed-environment"

```bash
# Используйте venv
source ci-venv/bin/activate
pip install ...

# Или напрямую
./ci-venv/bin/pip install ...
```

### "No module named 'aiogram'"

```bash
pip install -r requirements.txt
```

### Chrome не найден

```bash
export CHROME_BIN=/path/to/chrome
```

### Permission denied

```bash
chmod +x scripts/deploy.sh
```
