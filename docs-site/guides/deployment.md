# Деплой

Руководство по развёртыванию проекта на сервере.

## Требования к серверу

| Компонент | Минимум | Рекомендуется |
|-----------|---------|---------------|
| CPU | 1 vCPU | 2 vCPU |
| RAM | 2 GB | 4 GB |
| Disk | 10 GB | 20 GB (SSD) |
| OS | Ubuntu 20.04+ | Ubuntu 22.04 |

## Подготовка сервера

### 1. Обновление системы

```bash
sudo apt update && sudo apt upgrade -y
```

### 2. Установка Docker

```bash
# Установка Docker
curl -fsSL https://get.docker.com -o get-docker.sh
sudo sh get-docker.sh

# Добавление пользователя в группу docker
sudo usermod -aG docker $USER

# Перезайти в сессию
exit
# Заново войти на сервер
```

### 3. Установка Docker Compose

```bash
sudo curl -L "https://github.com/docker/compose/releases/latest/download/docker-compose-$(uname -s)-$(uname -m)" -o /usr/local/bin/docker-compose
sudo chmod +x /usr/local/bin/docker-compose
docker-compose --version
```

## Docker Compose деплой

### 1. Клонирование репозитория

```bash
git clone https://github.com/yourusername/commercial_real_estate.git
cd commercial_real_estate_analysis
```

### 2. Настройка конфигурации

```bash
# Создаём config.yaml
cp config.yaml.example config.yaml
nano config.yaml

# Добавляем ваши токены:
# - telegram_bot_token
# - yandex_geocoder_api_key
# - admin_user_ids
```

### 3. Настройка Google Sheets

```bash
# Создаём директорию для авторизации
mkdir -p google-auth

# Копируем файл сервисного аккаунта
# (загрузите с Google Cloud Console)
scp sa_gsheet.json user@server:~/commercial_real_estate_analysis/google-auth/
```

### 4. Запуск

```bash
docker-compose up -d
```

### 5. Проверка статуса

```bash
# Логи
docker-compose logs -f

# Статус контейнеров
docker-compose ps

# Перезапуск
docker-compose restart
```

## Структура docker-compose.yml

```yaml
version: '3.8'

services:
  bot:
    build: .
    container_name: cre-bot
    restart: unless-stopped
    volumes:
      - ./config.yaml:/app/config.yaml:ro
      - ./google-auth:/app/google-auth:ro
      - ./logs:/app/logs
      - ./bot_data:/app/bot_data
    environment:
      - TZ=Europe/Moscow
    healthcheck:
      test: ["CMD", "python", "-c", "import requests; requests.get('http://localhost:8080/health')"]
      interval: 30s
      timeout: 10s
      retries: 3
```

## Обновление на сервере

```bash
cd commercial_real_estate_analysis

# Получаем новые изменения
git pull

# Пересобираем и перезапускаем
docker-compose build
docker-compose up -d
```

## Мониторинг

### Логи

```bash
# Все логи
docker-compose logs -f

# Последние 100 строк
docker-compose logs --tail=100

# Только ошибки
docker-compose logs | grep -i error
```

### Healthcheck

Бот предоставляет endpoint для проверки здоровья:

```bash
curl http://localhost:8080/health
```

Ответ:
```json
{
  "status": "healthy",
  "bot_running": true,
  "uptime": "2h 15m 30s"
}
```

## Решение проблем

### Бот не запускается

```bash
# Проверьте логи
docker-compose logs bot

# Убедитесь что config.yaml корректен
docker-compose exec bot cat /app/config.yaml
```

### Ошибки геокодера

```bash
# Проверьте API ключ
docker-compose exec bot python -c "
from core.config import CONFIG
print(CONFIG.get('yandex_geocoder_api_key'))
"
```

### Очистка и переустановка

```bash
docker-compose down
docker system prune -af
docker-compose up -d --build
```

## Автозапуск при перезагрузке

Docker Compose автоматически перезапустит контейнеры при перезагрузке сервера благодаря `restart: unless-stopped`.

Для дополнительной надёжности можно создать systemd сервис:

```bash
sudo nano /etc/systemd/system/cre-bot.service
```

```ini
[Unit]
Description=Commercial Real Estate Bot
Requires=docker.service
After=docker.service

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=/home/user/commercial_real_estate_analysis
ExecStart=/usr/local/bin/docker-compose up -d
ExecStop=/usr/local/bin/docker-compose down
TimeoutStartSec=0

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl enable cre-bot
sudo systemctl start cre-bot
```
