# Деплой Commercial Real Estate Bot

## Сервер

- **IP:** 192.168.10.122 (приватный LAN — нужен Tailscale/VPN для доступа; см. ниже)
- **User:** n8n
- **Password:** `<SERVER_PASSWORD>` (GitHub-секрет `SERVER_PASSWORD`)
- **Путь:** /opt/commercial_real_estate/
- **Service:** cre-bot.service
- **Bot:** @nedvizhka_analys_with_ai_bot

> ⚠️ `192.168.10.122` — приватный IP. GitHub-hosted раннер из публичного интернета до него не достучится.
> Деплой из CI возможен только если раннер joins tailnet (Tailscale github-action + `TS_AUTHKEY`),
> либо self-hosted раннер в той же сети, либо у сервера есть публичный IP/порт-форвард.

## Первичная настройка сервера (один раз)

`deploy/setup_server.sh` — idempotent: apt-deps + Chrome, клон репо, venv + pip install,
установка `cre-bot.service`, enable. Запускать на сервере под `n8n` (нужен passwordless sudo):

```bash
scp deploy/setup_server.sh n8n@192.168.10.122:/tmp/
ssh n8n@192.168.10.122 'bash /tmp/setup_server.sh'
```

После этого первый деплой из GitHub Actions зольёт `.env` / `proxies.txt` / `sa_gsheet.json` и запустит сервис.

## Ручной деплой (обновление кода) — основной способ сейчас

Авто-деплой по push отключён (сервер приватный). Деплой — с локальной машины,
когда она в сети сервера (Tailscale `up --accept-routes` / та же LAN):

```bash
cd "/Users/artemsidnev/Documents/Projects/contracts/ГОША ПРОЕКТ/commercial_real_estate_analysis"
bash deploy/deploy_local.sh
```

`deploy_local.sh` делает всё: rsync кода → `.env` (с prod-флагами `LOCAL_MODE=false`,
`USE_PROXIES=true`, `CHROME_PROXY_MODE=forwarder`, `CIAN_HEADLESS=false`) →
`proxies.txt` и отдельные `proxies_cian.txt`/`proxies_torgi.txt` →
`google-auth/sa_gsheet.json` → `bot_data/*.session` → установка Xvfb → `pip install`
и `sudo systemctl restart cre-xvfb`/`cre-bot` → smoke-check.
Production Chrome работает в Xvfb на `DISPLAY=:99`, а не в headless. Для отдельных
маршрутов можно передать `CIAN_PROXIES_FILE` и `TORGI_PROXIES_FILE`; если они не
заданы, используется общий `PROXIES_FILE`.
Параметры через env: `SSH_HOST`, `SSH_USER`, `SERVER_PASSWORD`, `DEPLOY_PATH`, `PROXIES_FILE`.

---

## Быстрый деплой (обновление кода)

```bash
# 1. Копируем изменённые файлы на сервер
scp requirements.txt root@45.11.93.22:/opt/commercial_real_estate/
scp parser/google_sheets.py root@45.11.93.22:/opt/commercial_real_estate/parser/
scp core/geocoder.py root@45.11.93.22:/opt/commercial_real_estate/core/

# 2. На сервере: установить зависимости и перезапустить
ssh root@45.11.93.22 << 'EOF'
cd /opt/commercial_real_estate
source venv/bin/activate
pip install -r requirements.txt
systemctl restart cre-bot.service
journalctl -u cre-bot.service -n 20
EOF
```

---

## Полный деплой (все файлы)

```bash
# 1. Создаём архив (исключаем лишнее)
cd "/Users/artemsidnev/Documents/Projects/ГОША ПРОЕКТ/commercial_real_estate_analysis"
tar -czvf deploy.tar.gz \
  --exclude='*.pyc' \
  --exclude='__pycache__' \
  --exclude='.git' \
  --exclude='ci-venv' \
  --exclude='venv' \
  --exclude='logs/*' \
  --exclude='*.session' \
  --exclude='deploy.tar.gz' \
  .

# 2. Копируем на сервер
scp deploy.tar.gz root@45.11.93.22:/tmp/

# 3. Распаковываем и перезапускаем
ssh root@45.11.93.22 << 'EOF'
systemctl stop cre-bot.service
cd /opt/commercial_real_estate

# Бэкап важных данных
cp -r bot_data bot_data_backup_$(date +%Y%m%d_%H%M%S) 2>/dev/null || true

# Распаковываем
tar -xzvf /tmp/deploy.tar.gz --overwrite

# Устанавливаем зависимости
source venv/bin/activate
pip install -r requirements.txt

# Запускаем
systemctl start cre-bot.service
systemctl status cre-bot.service
EOF

# 4. Удаляем локальный архив
rm deploy.tar.gz
```

---

## Полезные команды

```bash
# SSH подключение
ssh root@45.11.93.22

# Статус бота
systemctl status cre-bot.service

# Логи в реальном времени
journalctl -u cre-bot.service -f --no-pager

# Последние 50 строк логов
journalctl -u cre-bot.service -n 50 --no-pager

# Перезапуск бота
systemctl restart cre-bot.service

# Остановка бота
systemctl stop cre-bot.service

# Запуск бота
systemctl start cre-bot.service

# Проверка окружения
cd /opt/commercial_real_estate && source venv/bin/activate && pip list
```

---

## Конфигурация systemd

Файл `/etc/systemd/system/cre-bot.service`:

```ini
[Unit]
Description=Commercial Real Estate Telegram Bot
After=network.target

[Service]
Type=simple
User=root
WorkingDirectory=/opt/commercial_real_estate
Environment=PATH=/opt/commercial_real_estate/venv/bin:/usr/local/bin:/usr/bin:/bin
ExecStart=/opt/commercial_real_estate/venv/bin/python run_bot.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

---

## Ключевые файлы

| Файл | Описание |
|------|----------|
| `config.yaml` | API ключи, радиус поиска |
| `bot_data/subscribers.json` | Подписчики |
| `bot_data/geocode_cache.json` | Кэш геокодирования |
| `cian_sale_all.csv` | Аналоги продажа |
| `cian_rent_all.csv` | Аналоги аренда |

---

## Зависимости

Ключевые библиотеки:
- `aiogram>=3.24.0` - Telegram Bot
- `yandex-geocoder>=3.0.0` - Геокодер
- `geopy>=2.4.0` - OSM fallback
- `selenium>=4.40.0` - CIAN парсер
- `google-api-python-client` - Google Sheets
- `fuzzywuzzy + python-Levenshtein` - Нечёткий поиск
- `pytz`, `schedule` - Таймзоны, планировщик

---

## Troubleshooting

**"TelegramConflictError"** - бот уже запущен:
```bash
ssh root@45.11.93.22 "systemctl stop cre-bot.service"
```

**"ModuleNotFoundError"** - зависимость не установлена:
```bash
ssh root@45.11.93.22 "cd /opt/commercial_real_estate && source venv/bin/activate && pip install MODULE_NAME"
```

**"Адрес не найден"** - проблема геокодера:
1. Проверить API ключ в config.yaml
2. Лимит 1000 запросов/день
3. OSM fallback должен работать

---

## Лимиты

- **Yandex Geocoder:** 1000 запросов/день
- **На пользователя:** 200 геокодирований/день (5 пользователей)
- **Оптимизация:** 1 геокодирование на запрос пользователя
- **Кэш:** персистентный (geocode_cache.json)
- **Аналоги:** 5 на тип (sale/rent)

5 пользователей × 200 запросов = 1000 геокодирований/день ✅
