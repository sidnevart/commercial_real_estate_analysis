# Инструкция по деплою на сервер

## Данные сервера
- **IP:** 45.11.93.22
- **Пользователь:** root
- **Пароль:** <SERVER_PASSWORD_FROM_.env>

---

## ЧАСТЬ 1: Команды на ЛОКАЛЬНОМ компьютере

### 1.1 Создание SSH-ключа (один раз)
```bash
# Если ключа ещё нет
ssh-keygen -t ed25519 -C "deploy@commercial_real_estate" -f ~/.ssh/id_deploy

# Копирование ключа на сервер (введите пароль: <SERVER_PASSWORD_FROM_.env>)
ssh-copy-id -i ~/.ssh/id_deploy root@45.11.93.22
```

### 1.2 Архивация и отправка проекта на сервер
```bash
cd "/Users/artemsidnev/Documents/Projects/ГОША ПРОЕКТ/commercial_real_estate_analysis"

# Создаём архив без лишних файлов
tar --exclude='.git' \
    --exclude='ci-venv' \
    --exclude='__pycache__' \
    --exclude='*.pyc' \
    --exclude='.pytest_cache' \
    --exclude='logs/*.log' \
    --exclude='*.csv' \
    -czvf /tmp/cre_deploy.tar.gz .

# Отправляем на сервер (введите пароль: <SERVER_PASSWORD_FROM_.env>)
scp /tmp/cre_deploy.tar.gz root@45.11.93.22:/root/
```

---

## ЧАСТЬ 2: Команды на СЕРВЕРЕ

### 2.1 Подключение к серверу
```bash
ssh root@45.11.93.22
# Пароль: <SERVER_PASSWORD_FROM_.env>
```

### 2.2 Установка зависимостей системы (один раз)
```bash
# Обновление системы
apt update && apt upgrade -y

# Установка Python и необходимых пакетов
apt install -y python3.12 python3.12-venv python3-pip git wget curl

# Установка Chrome для парсера (опционально)
wget -q -O - https://dl.google.com/linux/linux_signing_key.pub | apt-key add -
echo "deb [arch=amd64] http://dl.google.com/linux/chrome/deb/ stable main" > /etc/apt/sources.list.d/google-chrome.list
apt update && apt install -y google-chrome-stable

# Установка дополнительных зависимостей
apt install -y libpq-dev build-essential
```

### 2.3 Развёртывание проекта
```bash
# Создаём директорию проекта
mkdir -p /opt/commercial_real_estate
cd /opt/commercial_real_estate

# Распаковываем архив
tar -xzvf /root/cre_deploy.tar.gz

# Создаём виртуальное окружение
python3.12 -m venv venv

# Активируем и устанавливаем зависимости
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

### 2.4 Настройка переменных окружения
```bash
cat > /opt/commercial_real_estate/.env << 'EOF'
# Telegram Bot
BOT_TOKEN=<TELEGRAM_BOT_TOKEN_FROM_.env>
ADMIN_IDS=764315256
WORK_CHAT_ID=-1002281270498

# Yandex Geocoding
YANDEX_GEOCODER_API_KEY=<YANDEX_GEOCODER_API_KEY_FROM_.env>

# GPT API (если есть)
# GPT_TUNNEL_API_KEY=your_key_here

# Режим работы
LOCAL_MODE=false
EOF
```

### 2.5 Создание systemd-сервиса для бота
```bash
cat > /etc/systemd/system/cre-bot.service << 'EOF'
[Unit]
Description=Commercial Real Estate Analysis Bot
After=network.target

[Service]
Type=simple
User=root
WorkingDirectory=/opt/commercial_real_estate
Environment=PATH=/opt/commercial_real_estate/venv/bin
EnvironmentFile=/opt/commercial_real_estate/.env
ExecStart=/opt/commercial_real_estate/venv/bin/python run_bot.py
Restart=always
RestartSec=10

# Логирование
StandardOutput=append:/opt/commercial_real_estate/logs/bot.log
StandardError=append:/opt/commercial_real_estate/logs/bot_error.log

[Install]
WantedBy=multi-user.target
EOF
```

### 2.6 Создание systemd-сервиса для парсера
```bash
cat > /etc/systemd/system/cre-parser.service << 'EOF'
[Unit]
Description=Commercial Real Estate Parser
After=network.target

[Service]
Type=simple
User=root
WorkingDirectory=/opt/commercial_real_estate
Environment=PATH=/opt/commercial_real_estate/venv/bin
EnvironmentFile=/opt/commercial_real_estate/.env
ExecStart=/opt/commercial_real_estate/venv/bin/python run_parser.py
Restart=always
RestartSec=60

# Логирование
StandardOutput=append:/opt/commercial_real_estate/logs/parser.log
StandardError=append:/opt/commercial_real_estate/logs/parser_error.log

[Install]
WantedBy=multi-user.target
EOF
```

### 2.7 Создание директории для логов и запуск
```bash
# Создаём директорию для логов
mkdir -p /opt/commercial_real_estate/logs
mkdir -p /opt/commercial_real_estate/bot_data
mkdir -p /opt/commercial_real_estate/data

# Перезагружаем systemd
systemctl daemon-reload

# Включаем автозапуск
systemctl enable cre-bot
systemctl enable cre-parser

# Запускаем сервисы
systemctl start cre-bot
systemctl start cre-parser

# Проверяем статус
systemctl status cre-bot
systemctl status cre-parser
```

---

## ЧАСТЬ 3: Полезные команды

### Просмотр логов
```bash
# Логи бота
journalctl -u cre-bot -f

# Или через файлы
tail -f /opt/commercial_real_estate/logs/bot.log

# Логи парсера
journalctl -u cre-parser -f
```

### Перезапуск сервисов
```bash
systemctl restart cre-bot
systemctl restart cre-parser
```

### Остановка сервисов
```bash
systemctl stop cre-bot
systemctl stop cre-parser
```

### Обновление кода
```bash
# На локальном компьютере:
cd "/Users/artemsidnev/Documents/Projects/ГОША ПРОЕКТ/commercial_real_estate_analysis"
tar --exclude='.git' --exclude='ci-venv' --exclude='__pycache__' --exclude='*.pyc' --exclude='.pytest_cache' --exclude='logs/*.log' --exclude='*.csv' -czvf /tmp/cre_deploy.tar.gz .
scp /tmp/cre_deploy.tar.gz root@45.11.93.22:/root/

# На сервере:
cd /opt/commercial_real_estate
systemctl stop cre-bot cre-parser
tar -xzvf /root/cre_deploy.tar.gz
source venv/bin/activate
pip install -r requirements.txt
systemctl start cre-bot cre-parser
```

---

## ЧАСТЬ 4: Быстрый деплой (ОДНА КОМАНДА)

### Скрипт для быстрого деплоя (запустить на локальном компе)
```bash
#!/bin/bash
# deploy.sh

SERVER="root@45.11.93.22"
PROJECT_DIR="/Users/artemsidnev/Documents/Projects/ГОША ПРОЕКТ/commercial_real_estate_analysis"
REMOTE_DIR="/opt/commercial_real_estate"

echo "📦 Создаём архив..."
cd "$PROJECT_DIR"
tar --exclude='.git' --exclude='ci-venv' --exclude='__pycache__' --exclude='*.pyc' --exclude='.pytest_cache' --exclude='logs/*.log' --exclude='*.csv' -czvf /tmp/cre_deploy.tar.gz .

echo "🚀 Отправляем на сервер..."
scp /tmp/cre_deploy.tar.gz $SERVER:/root/

echo "🔧 Выполняем деплой на сервере..."
ssh $SERVER << 'ENDSSH'
cd /opt/commercial_real_estate
systemctl stop cre-bot cre-parser 2>/dev/null || true
tar -xzvf /root/cre_deploy.tar.gz
source venv/bin/activate
pip install -r requirements.txt --quiet
systemctl start cre-bot cre-parser
echo "✅ Деплой завершен!"
systemctl status cre-bot --no-pager
ENDSSH

echo "✅ Готово!"
```

---

## ЧАСТЬ 5: Проверка работоспособности

### На сервере:
```bash
# Проверка что бот работает
curl -s "https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN_FROM_.env>/getMe" | python3 -m json.tool

# Проверка процессов
ps aux | grep python

# Проверка портов (если есть веб-интерфейс)
netstat -tlnp | grep python

# Проверка логов на ошибки
tail -100 /opt/commercial_real_estate/logs/bot.log | grep -i error
```

### В Telegram:
1. Найдите бота @your_bot_name
2. Отправьте `/start`
3. Проверьте `/help`
4. Попробуйте `/market` или `/evaluate`

---

## Устранение проблем

### Бот не запускается
```bash
# Проверяем логи
journalctl -u cre-bot -n 50

# Проверяем права на файлы
chown -R root:root /opt/commercial_real_estate
chmod -R 755 /opt/commercial_real_estate
```

### Проблемы с зависимостями
```bash
cd /opt/commercial_real_estate
source venv/bin/activate
pip install --upgrade -r requirements.txt --force-reinstall
```

### Проблемы с Chrome (для парсера)
```bash
# Проверяем установку Chrome
google-chrome --version

# Устанавливаем ChromeDriver
pip install webdriver-manager
```

---

## Текущее покрытие тестами: 89%

Тесты: **576 passed**, 1 skipped
Модули на 100%: database.py, models.py, config.py
Минимальное покрытие: telegram_bot.py (83%), deduplication_db.py (83%)

---

## 🚀 Быстрый деплой обновления (с локального Mac)

### Одна команда для деплоя:

```bash
cd "/Users/artemsidnev/Documents/Projects/ГОША ПРОЕКТ/commercial_real_estate_analysis"

# Создать архив только изменённых файлов
tar -czvf /tmp/quick_update.tar.gz \
  config.yaml \
  bot/analog_search.py \
  bot/telegram_bot.py \
  bot/handlers/market_analysis.py \
  parser/google_sheets.py

# Скопировать и применить на сервере
sshpass -p '<SERVER_PASSWORD_FROM_.env>' scp /tmp/quick_update.tar.gz root@45.11.93.22:/opt/commercial_real_estate/

# Распаковать и перезапустить
sshpass -p '<SERVER_PASSWORD_FROM_.env>' ssh root@45.11.93.22 "cd /opt/commercial_real_estate && \
  tar -xzvf quick_update.tar.gz && \
  pkill -f 'run_bot.py' || true && \
  sleep 2 && \
  nohup /opt/commercial_real_estate/venv/bin/python run_bot.py > /tmp/bot.log 2>&1 &"
```

### Проверка после деплоя:

```bash
sshpass -p '<SERVER_PASSWORD_FROM_.env>' ssh root@45.11.93.22 "ps aux | grep run_bot | grep -v grep && tail -10 /tmp/bot.log"
```

---

## 🧪 E2E тест фильтрации по радиусу

```bash
cd "/Users/artemsidnev/Documents/Projects/ГОША ПРОЕКТ/commercial_real_estate_analysis"
./ci-venv/bin/python -m pytest tests/e2e/test_radius_filtering.py -v -s
```
