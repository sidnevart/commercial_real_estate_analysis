#!/usr/bin/env bash
set -euo pipefail

# =============================================================================
# Deploy script for Commercial Real Estate Analysis Platform
# =============================================================================
# Безопасный деплой на VPS через SSH с использованием Docker
#
# ИСПОЛЬЗОВАНИЕ:
#   export DEPLOY_HOST="your_server_ip"
#   export DEPLOY_USER="root"  # или другой пользователь с docker правами
#   export APP_DIR="/opt/commercial_real_estate"
#   ./scripts/deploy.sh
#
# ВАЖНО:
#   - SSH-ключ должен быть настроен (ssh-copy-id user@host)
#   - На сервере должен быть установлен Docker и Docker Compose
#   - .env файл с секретами должен быть на сервере в $APP_DIR/.env
# =============================================================================

# Цвета для вывода
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

# Проверка обязательных переменных
REQUIRED_VARS=(DEPLOY_HOST DEPLOY_USER APP_DIR)
for var in "${REQUIRED_VARS[@]}"; do
  if [[ -z "${!var:-}" ]]; then
    echo -e "${RED}ERROR: $var is not set${NC}" >&2
    echo "Пример:"
    echo "  export DEPLOY_HOST='123.45.67.89'"
    echo "  export DEPLOY_USER='root'"
    echo "  export APP_DIR='/opt/commercial_real_estate'"
    exit 1
  fi
done

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.yml}"
SSH_TARGET="${DEPLOY_USER}@${DEPLOY_HOST}"

echo -e "${GREEN}=== Commercial Real Estate Platform Deployment ===${NC}"
echo "Target: ${SSH_TARGET}"
echo "App directory: ${APP_DIR}"
echo ""

# 1. Проверка SSH доступа
echo -e "${YELLOW}[1/7] Проверка SSH доступа...${NC}"
if ! ssh -o ConnectTimeout=5 -o BatchMode=yes "${SSH_TARGET}" "echo 'SSH OK'" 2>/dev/null; then
    echo -e "${RED}ERROR: Не удалось подключиться к ${SSH_TARGET}${NC}"
    echo "Настройте SSH-ключ: ssh-copy-id ${SSH_TARGET}"
    exit 1
fi
echo -e "${GREEN}✓ SSH доступ OK${NC}"

# 2. Проверка и установка Docker
echo -e "${YELLOW}[2/7] Проверка Docker на сервере...${NC}"
ssh "${SSH_TARGET}" bash << 'ENDSSH'
set -e
if ! command -v docker >/dev/null 2>&1; then
  echo "Docker не найден. Устанавливаю..."
  apt-get update -qq
  apt-get install -y -qq ca-certificates curl
  install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  chmod a+r /etc/apt/keyrings/docker.asc
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | tee /etc/apt/sources.list.d/docker.list > /dev/null
  apt-get update -qq
  apt-get install -y -qq docker-ce docker-ce-cli containerd.io docker-compose-plugin
  systemctl enable docker
  systemctl start docker
  echo "✓ Docker установлен"
else
  echo "✓ Docker уже установлен"
fi
ENDSSH

# 3. Создание директории
echo -e "${YELLOW}[3/7] Подготовка директории проекта...${NC}"
ssh "${SSH_TARGET}" "mkdir -p ${APP_DIR} && mkdir -p ${APP_DIR}/{logs,data,bot_data}"
echo -e "${GREEN}✓ Директории созданы${NC}"

# 4. Синхронизация файлов
echo -e "${YELLOW}[4/7] Синхронизация файлов проекта...${NC}"
rsync -avz --delete \
    --exclude='.git' \
    --exclude='*.pyc' \
    --exclude='__pycache__' \
    --exclude='.env' \
    --exclude='.env.local' \
    --exclude='venv' \
    --exclude='ci-venv' \
    --exclude='logs/*' \
    --exclude='data/daily_counter.json' \
    --exclude='*.log' \
    ./ "${SSH_TARGET}:${APP_DIR}/"
echo -e "${GREEN}✓ Файлы синхронизированы${NC}"

# 5. Проверка .env файла
echo -e "${YELLOW}[5/7] Проверка конфигурации...${NC}"
ENV_CHECK=$(ssh "${SSH_TARGET}" "cd ${APP_DIR} && if [ ! -f .env ]; then echo 'missing'; else echo 'ok'; fi")

if [ "$ENV_CHECK" = "missing" ]; then
    echo -e "${YELLOW}⚠ .env файл не найден! Создаю шаблон из .env.example...${NC}"
    ssh "${SSH_TARGET}" "cd ${APP_DIR} && cp .env.example .env"
    echo -e "${RED}ВНИМАНИЕ: Отредактируйте ${APP_DIR}/.env с реальными значениями!${NC}"
    echo "Подключитесь: ssh ${SSH_TARGET}"
    echo "Отредактируйте файл: nano ${APP_DIR}/.env"
    echo ""
    echo "После настройки .env запустите деплой снова."
    exit 1
fi
echo -e "${GREEN}✓ .env файл найден${NC}"

# 6. Сборка и запуск контейнеров
echo -e "${YELLOW}[6/7] Сборка и запуск Docker контейнеров...${NC}"
ssh "${SSH_TARGET}" bash << ENDSSH
set -e
cd ${APP_DIR}

if command -v docker compose >/dev/null 2>&1; then
  DC="docker compose"
else
  DC="docker-compose"
fi

echo "Останавливаю старые контейнеры..."
\${DC} -f ${COMPOSE_FILE} down || true

echo "Собираю новый образ..."
\${DC} -f ${COMPOSE_FILE} build

echo "Запускаю контейнеры..."
\${DC} -f ${COMPOSE_FILE} up -d

echo "Ожидание запуска (10 сек)..."
sleep 10
ENDSSH
echo -e "${GREEN}✓ Контейнеры запущены${NC}"

# 7. Проверка состояния
echo -e "${YELLOW}[7/7] Проверка состояния сервиса...${NC}"
ssh "${SSH_TARGET}" bash << ENDSSH
cd ${APP_DIR}

if command -v docker compose >/dev/null 2>&1; then
  DC="docker compose"
else
  DC="docker-compose"
fi

echo "=== Статус контейнеров ==="
\${DC} ps

echo ""
echo "=== Проверка healthcheck ==="
BOT_CONTAINER_ID=\$(\${DC} ps -q bot || true)

if [[ -n "\${BOT_CONTAINER_ID}" ]]; then
  HEALTH=\$(docker inspect --format='{{.State.Health.Status}}' \${BOT_CONTAINER_ID} 2>/dev/null || echo "no healthcheck")
  echo "Healthcheck status: \${HEALTH}"
  
  if [[ "\${HEALTH}" == "healthy" ]] || [[ "\${HEALTH}" == "no healthcheck" ]]; then
    echo -e "${GREEN}✓ Сервис работает${NC}"
  else
    echo -e "${YELLOW}⚠ Healthcheck: \${HEALTH}${NC}"
    echo "Последние 30 строк логов:"
    \${DC} logs --tail=30 bot
  fi
else
  echo -e "${RED}✗ Контейнер bot не найден${NC}"
  exit 1
fi
ENDSSH

echo ""
echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}✓ Деплой завершён успешно!${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""
echo "Полезные команды:"
echo "  Логи (live):       ssh ${SSH_TARGET} 'cd ${APP_DIR} && docker compose logs -f'"
echo "  Перезапуск:        ssh ${SSH_TARGET} 'cd ${APP_DIR} && docker compose restart'"
echo "  Остановка:         ssh ${SSH_TARGET} 'cd ${APP_DIR} && docker compose down'"
echo "  Статус:            ssh ${SSH_TARGET} 'cd ${APP_DIR} && docker compose ps'"
echo ""


