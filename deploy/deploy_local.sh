#!/usr/bin/env bash
# Ручной деплой commercial_real_estate на 192.168.10.122 с локальной машины.
# Запускать КОГДА Мак в сети сервера (Tailscale up --accept-routes / та же LAN).
#
#   bash deploy/deploy_local.sh
#
# Опциональные env:
#   SSH_HOST=192.168.10.122 SSH_USER=n8n SSH_PORT=22 SERVER_PASSWORD=<set-via-env>
#   DEPLOY_PATH=/opt/commercial_real_estate
#   PROXIES_FILE="$HOME/Downloads/Proxy Servers.txt"
#   CIAN_PROXIES_FILE=/path/to/cian-proxies.txt
#   TORGI_PROXIES_FILE=/path/to/torgi-proxies.txt
#   DEPLOY_USE_PROXIES=false  # прямой доступ к CIAN/Torgi
#   SERVICE_NAME=cre-bot.service
#
# Что делает: rsync кода -> scp .env/proxies/sa_gsheet/session -> pip install ->
# sudo systemctl restart -> smoke-check. Секреты берёт из локальных .env,
# google-auth/sa_gsheet.json, bot_data/*.session и PROXIES_FILE.
set -euo pipefail

SSH_HOST="${SSH_HOST:-192.168.10.122}"
SSH_USER="${SSH_USER:-n8n}"
SSH_PORT="${SSH_PORT:-22}"
# Пароль НЕ захардкожен. Задай: export SERVER_PASSWORD=...  (или используй SSH-ключ без пароля)
SERVER_PASSWORD="${SERVER_PASSWORD:-}"
DEPLOY_PATH="${DEPLOY_PATH:-/opt/commercial_real_estate}"
SERVICE_NAME="${SERVICE_NAME:-cre-bot.service}"
PROXIES_FILE="${PROXIES_FILE:-$HOME/Downloads/Proxy Servers.txt}"
CIAN_PROXIES_FILE="${CIAN_PROXIES_FILE:-$PROXIES_FILE}"
TORGI_PROXIES_FILE="${TORGI_PROXIES_FILE:-$PROXIES_FILE}"
DEPLOY_USE_PROXIES="${DEPLOY_USE_PROXIES:-true}"
DEPLOY_USE_PROXIES="$(printf '%s' "$DEPLOY_USE_PROXIES" | tr '[:upper:]' '[:lower:]')"

case "$DEPLOY_USE_PROXIES" in
  true|false) ;;
  *) echo "ERROR: DEPLOY_USE_PROXIES должен быть true или false" >&2; exit 2 ;;
esac

# Рабочая директория — корень репо (родитель deploy/)
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

SSH_OPTS="-o StrictHostKeyChecking=accept-new -o ConnectTimeout=15 -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR"
if [ -n "${SERVER_PASSWORD}" ]; then
  export SSHPASS="$SERVER_PASSWORD"
  SSH_BASE="sshpass -e ssh $SSH_OPTS -p $SSH_PORT"
  SCP_BASE="sshpass -e scp $SSH_OPTS -P $SSH_PORT"
  RSYNC_E="sshpass -e ssh $SSH_OPTS -p $SSH_PORT"
else
  SSH_BASE="ssh $SSH_OPTS -p $SSH_PORT"
  SCP_BASE="scp $SSH_OPTS -P $SSH_PORT"
  RSYNC_E="ssh $SSH_OPTS -p $SSH_PORT"
fi

echo "==> Цель: $SSH_USER@$SSH_HOST:$SSH_PORT  -> $DEPLOY_PATH"

echo "==> Проверка связи..."
$SSH_BASE "$SSH_USER@$SSH_HOST" 'echo OK; whoami' || { echo "ERROR: не достучаться до $SSH_HOST (Tailscale/сеть?)"; exit 1; }

echo "==> rsync кода -> $DEPLOY_PATH"
$SSH_BASE "$SSH_USER@$SSH_HOST" "mkdir -p '$DEPLOY_PATH'"
rsync -az --delete \
  -e "$RSYNC_E" \
  --exclude ".git/" --exclude ".github/" --exclude ".pytest_cache/" \
  --exclude "__pycache__/" --exclude "*.pyc" --exclude "*.pyo" \
  --exclude ".venv/" --exclude "venv/" --exclude "ci-venv/" \
  --exclude "logs/" --exclude "bot_data/*.session" \
  --exclude "data/offers_cache.db" --exclude "data/dedupe.db" \
  --exclude "proxies.txt" --exclude ".env" --exclude "google-auth/" \
  --exclude "deploy.tar.gz" --exclude "*.xlsx" --exclude "*.csv" \
  ./ "$SSH_USER@$SSH_HOST:$DEPLOY_PATH/"

echo "==> .env (prod-флаги включаются на лету)"
if [ ! -f "$REPO_ROOT/.env" ]; then
  echo "WARN: локальный .env не найден — .env не зальётся; создай его по .env.example"
else
  cp "$REPO_ROOT/.env" /tmp/cre_env.prod
  # Принудительно prod-режим + выбранный сетевой маршрут + Xvfb.
  for kv in "LOCAL_MODE=false" "PARSER_ENABLED=true" "SCHEDULER_ENABLED=true" \
            "USE_PROXIES=$DEPLOY_USE_PROXIES" "CHROME_PROXY_MODE=forwarder" "CIAN_HEADLESS=false" \
            "CIAN_PROXY_FILE=$DEPLOY_PATH/proxies_cian.txt" \
            "TORGI_PROXY_FILE=$DEPLOY_PATH/proxies_torgi.txt"; do
    k="${kv%%=*}"
    if grep -q "^$k=" /tmp/cre_env.prod; then
      sed -i '' "s|^$k=.*|$kv|" /tmp/cre_env.prod 2>/dev/null || sed -i "s|^$k=.*|$kv|" /tmp/cre_env.prod
    else
      echo "$kv" >> /tmp/cre_env.prod
    fi
  done
  $SCP_BASE /tmp/cre_env.prod "$SSH_USER@$SSH_HOST:$DEPLOY_PATH/.env"
  $SSH_BASE "$SSH_USER@$SSH_HOST" "chmod 600 '$DEPLOY_PATH/.env'"
  rm -f /tmp/cre_env.prod
fi

echo "==> proxies.txt <- $PROXIES_FILE"
if [ -f "$PROXIES_FILE" ]; then
  $SCP_BASE "$PROXIES_FILE" "$SSH_USER@$SSH_HOST:$DEPLOY_PATH/proxies.txt"
  $SSH_BASE "$SSH_USER@$SSH_HOST" "chmod 600 '$DEPLOY_PATH/proxies.txt'"
else
  echo "WARN: $PROXIES_FILE не найден — proxies.txt не обновлён"
fi

echo "==> proxies_cian.txt <- $CIAN_PROXIES_FILE"
if [ -f "$CIAN_PROXIES_FILE" ]; then
  $SCP_BASE "$CIAN_PROXIES_FILE" "$SSH_USER@$SSH_HOST:$DEPLOY_PATH/proxies_cian.txt"
  $SSH_BASE "$SSH_USER@$SSH_HOST" "chmod 600 '$DEPLOY_PATH/proxies_cian.txt'"
else
  echo "WARN: $CIAN_PROXIES_FILE не найден — proxies_cian.txt не обновлён"
fi

echo "==> proxies_torgi.txt <- $TORGI_PROXIES_FILE"
if [ -f "$TORGI_PROXIES_FILE" ]; then
  $SCP_BASE "$TORGI_PROXIES_FILE" "$SSH_USER@$SSH_HOST:$DEPLOY_PATH/proxies_torgi.txt"
  $SSH_BASE "$SSH_USER@$SSH_HOST" "chmod 600 '$DEPLOY_PATH/proxies_torgi.txt'"
else
  echo "WARN: $TORGI_PROXIES_FILE не найден — proxies_torgi.txt не обновлён"
fi

echo "==> google-auth/sa_gsheet.json"
if [ -f "$REPO_ROOT/google-auth/sa_gsheet.json" ]; then
  $SSH_BASE "$SSH_USER@$SSH_HOST" "mkdir -p '$DEPLOY_PATH/google-auth'"
  $SCP_BASE "$REPO_ROOT/google-auth/sa_gsheet.json" "$SSH_USER@$SSH_HOST:$DEPLOY_PATH/google-auth/sa_gsheet.json"
  $SSH_BASE "$SSH_USER@$SSH_HOST" "chmod 600 '$DEPLOY_PATH/google-auth/sa_gsheet.json'"
else
  echo "WARN: google-auth/sa_gsheet.json не найден"
fi

echo "==> bot_data/*.session (если есть)"
shopt -s nullglob 2>/dev/null || true
for f in "$REPO_ROOT"/bot_data/*.session; do
  $SSH_BASE "$SSH_USER@$SSH_HOST" "mkdir -p '$DEPLOY_PATH/bot_data'"
  $SCP_BASE "$f" "$SSH_USER@$SSH_HOST:$DEPLOY_PATH/bot_data/$(basename "$f")"
  $SSH_BASE "$SSH_USER@$SSH_HOST" "chmod 600 '$DEPLOY_PATH/bot_data/$(basename "$f")'"
done

echo "==> pip install + restart $SERVICE_NAME"
$SSH_BASE "$SSH_USER@$SSH_HOST" "set -e
  cd '$DEPLOY_PATH'
  test -f .env
  python3 -m venv venv 2>/dev/null || true
  ./venv/bin/python -m pip install --upgrade pip
  ./venv/bin/pip install -r requirements.txt
  if ! command -v Xvfb >/dev/null 2>&1; then
    sudo apt-get update -y
    sudo apt-get install -y xvfb
  fi
  if [ -f deploy/systemd/cre-bot.service ]; then
    sudo cp deploy/systemd/cre-bot.service /etc/systemd/system/cre-bot.service
    sudo cp deploy/systemd/cre-xvfb.service /etc/systemd/system/cre-xvfb.service
    sudo systemctl daemon-reload
  fi
  sudo systemctl enable cre-xvfb.service
  sudo systemctl enable '$SERVICE_NAME' 2>/dev/null || true
  sudo systemctl restart cre-xvfb.service
  sudo systemctl restart '$SERVICE_NAME'
  sleep 6
  sudo systemctl is-active --quiet cre-xvfb.service
  sudo systemctl is-active --quiet '$SERVICE_NAME' && echo 'OK: $SERVICE_NAME active' || { echo 'FAIL: $SERVICE_NAME'; sudo journalctl -u '$SERVICE_NAME' -n 40 --no-pager; exit 1; }
"

echo "==> Деплой завершён. Логи: ssh $SSH_USER@$SSH_HOST 'sudo journalctl -u $SERVICE_NAME -f --no-pager'"
