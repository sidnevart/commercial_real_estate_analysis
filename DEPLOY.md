# Быстрый гайд по деплою

## Подготовка (один раз)

### 1. Настройка SSH-ключа

На вашем компьютере:

```bash
# Создать ключ (если ещё нет)
ssh-keygen -t ed25519 -C "deploy"

# Скопировать на сервер (введите пароль один раз)
ssh-copy-id root@YOUR_SERVER_IP

# Проверить что работает без пароля
ssh root@YOUR_SERVER_IP "echo OK"
```

### 2. Задать переменные для деплоя

```bash
export DEPLOY_HOST="YOUR_SERVER_IP"      # например: 123.45.67.89
export DEPLOY_USER="root"                # или другой пользователь с docker
export APP_DIR="/opt/commercial_real_estate"
```

Можно добавить в `~/.bashrc` или `~/.zshrc` чтобы не вводить каждый раз:

```bash
echo 'export DEPLOY_HOST="123.45.67.89"' >> ~/.zshrc
echo 'export DEPLOY_USER="root"' >> ~/.zshrc
echo 'export APP_DIR="/opt/commercial_real_estate"' >> ~/.zshrc
source ~/.zshrc
```

---

## Первый деплой

### Шаг 1: Запустить скрипт

```bash
./scripts/deploy.sh
```

Скрипт остановится с сообщением о создании `.env` файла.

### Шаг 2: Настроить секреты на сервере

Подключиться к серверу:
```bash
ssh $DEPLOY_USER@$DEPLOY_HOST
```

Отредактировать `.env`:
```bash
cd /opt/commercial_real_estate
nano .env
```

Заполнить реальными значениями:
```env
TELEGRAM_BOT_TOKEN=1234567890:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw
YANDEX_GEOCODER_API_KEY=ваш_ключ_яндекса_здесь
```

Сохранить: `Ctrl+O`, `Enter`, `Ctrl+X`

Выйти с сервера: `exit`

### Шаг 3: Деплой снова

```bash
./scripts/deploy.sh
```

Теперь всё запустится! ✅

---

## Обновление проекта (повторный деплой)

После первой настройки просто запускайте:

```bash
./scripts/deploy.sh
```

Скрипт автоматически:
- Синхронизирует код на сервер
- Пересоберёт Docker образ
- Перезапустит контейнеры
- Проверит healthcheck

---

## Полезные команды

### Логи в реальном времени
```bash
ssh $DEPLOY_USER@$DEPLOY_HOST 'cd $APP_DIR && docker compose logs -f'
```

### Перезапуск бота
```bash
ssh $DEPLOY_USER@$DEPLOY_HOST 'cd $APP_DIR && docker compose restart'
```

### Остановка
```bash
ssh $DEPLOY_USER@$DEPLOY_HOST 'cd $APP_DIR && docker compose down'
```

### Статус контейнеров
```bash
ssh $DEPLOY_USER@$DEPLOY_HOST 'cd $APP_DIR && docker compose ps'
```

### Зайти внутрь контейнера
```bash
ssh $DEPLOY_USER@$DEPLOY_HOST 'cd $APP_DIR && docker compose exec bot bash'
```

---

## Troubleshooting

### Ошибка: "Permission denied (publickey)"

SSH-ключ не настроен. Выполните:
```bash
ssh-copy-id $DEPLOY_USER@$DEPLOY_HOST
```

### Ошибка: "DEPLOY_HOST is not set"

Задайте переменные окружения:
```bash
export DEPLOY_HOST="YOUR_SERVER_IP"
export DEPLOY_USER="root"
export APP_DIR="/opt/commercial_real_estate"
```

### Контейнер не запускается (unhealthy)

Проверьте логи:
```bash
ssh $DEPLOY_USER@$DEPLOY_HOST 'cd $APP_DIR && docker compose logs bot'
```

Чаще всего это неправильный `TELEGRAM_BOT_TOKEN` в `.env` файле на сервере.

### Нужно изменить .env на сервере

```bash
ssh $DEPLOY_USER@$DEPLOY_HOST
nano /opt/commercial_real_estate/.env
# Сохранить и перезапустить
docker compose restart
```

---

## Безопасность

✅ **ДА:**
- SSH-ключи для доступа к серверу
- `.env` файл только на сервере
- `.env` в `.gitignore`
- Переменные окружения для секретов

❌ **НЕТ:**
- Никогда не коммитьте токены/пароли в git
- Не передавайте пароли через переменные окружения в скриптах
- Не печатайте секреты в логах
