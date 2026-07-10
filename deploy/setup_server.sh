#!/usr/bin/env bash
# Idempotent bootstrap сервера 192.168.10.122 для commercial_real_estate.
# Запускать НА сервере под юзером n8n (нужен passwordless sudo для apt/systemctl/cp в /etc).
#   scp deploy/setup_server.sh n8n@192.168.10.122:/tmp/ && ssh n8n@192.168.10.122 'bash /tmp/setup_server.sh'
#
# Что делает: ставит системные deps + Chrome, клонирует/обновляет репо, venv + pip install,
# устанавливает systemd-юниты и включает cre-bot. Безопасно перезапускать.
set -euo pipefail

DEPLOY_PATH="${DEPLOY_PATH:-/opt/commercial_real_estate}"
REPO_URL="${REPO_URL:-https://github.com/sidnevart/commercial_real_estate_analysis.git}"
BRANCH="${BRANCH:-main}"

echo "==> DEPLOY_PATH=$DEPLOY_PATH  BRANCH=$BRANCH"

if ! sudo -n true 2>/dev/null; then
  echo "ERROR: нужен passwordless sudo у $(whoami) (apt/systemctl). Настрой sudoers NOPASSWD или запусти от root." >&2
  exit 1
fi

echo "==> apt: системные зависимости"
sudo apt-get update -y
sudo apt-get install -y python3 python3-venv python3-pip git curl unzip wget \
  xvfb \
  fonts-liberation libnss3 libxss1 libasound2t64 libatk-bridge2.0-0 libgtk-3-0 libgbm1 \
  2>/dev/null || sudo apt-get install -y python3 python3-venv python3-pip git curl unzip wget xvfb fonts-liberation

echo "==> Chrome (Chrome-for-Testing предпочтительнее для --load-extension; fallback — google-chrome-stable)"
if ! command -v google-chrome >/dev/null 2>&1 && ! command -v google-chrome-stable >/dev/null 2>&1 && ! command -v chromium >/dev/null 2>&1; then
  wget -q -O /tmp/chrome.deb "https://dl.google.com/linux/direct/google-chrome-stable_current_amd64.deb"
  sudo apt-get install -y /tmp/chrome.deb || sudo apt-get install -yf
  rm -f /tmp/chrome.deb
fi
echo "Chrome: $(google-chrome --version 2>/dev/null || google-chrome-stable --version 2>/dev/null || chromium --version 2>/dev/null || echo 'НЕ найден!')"

echo "==> Клон/обновление репо -> $DEPLOY_PATH"
if [ -d "$DEPLOY_PATH/.git" ]; then
  cd "$DEPLOY_PATH"
  sudo -n git fetch --quiet origin "$BRANCH" || git fetch --quiet origin "$BRANCH"
  sudo -n git reset --hard "origin/$BRANCH" || git reset --hard "origin/$BRANCH"
else
  sudo -n git clone --branch "$BRANCH" "$REPO_URL" "$DEPLOY_PATH" || git clone --branch "$BRANCH" "$REPO_URL" "$DEPLOY_PATH"
  sudo -n chown -R "$USER:$USER" "$DEPLOY_PATH" 2>/dev/null || true
fi

cd "$DEPLOY_PATH"
echo "==> venv + pip install"
python3 -m venv venv
./venv/bin/python -m pip install --upgrade pip
./venv/bin/pip install -r requirements.txt

echo "==> systemd-юниты"
sudo cp deploy/systemd/cre-bot.service /etc/systemd/system/cre-bot.service
sudo cp deploy/systemd/cre-xvfb.service /etc/systemd/system/cre-xvfb.service
if [ -f deploy/systemd/cian-csv-sanitize.service ]; then
  sudo cp deploy/systemd/cian-csv-sanitize.service /etc/systemd/system/cian-csv-sanitize.service
  sudo cp deploy/systemd/cian-csv-sanitize.timer /etc/systemd/system/cian-csv-sanitize.timer 2>/dev/null || true
fi
sudo systemctl daemon-reload
sudo systemctl enable cre-xvfb.service
sudo systemctl enable cre-bot.service

# ПЕРВЫЙ старт — только если .env/секреты уже на месте (их кладёт deploy.yml из GitHub-секретов).
if [ -f "$DEPLOY_PATH/.env" ] && grep -q '^TELEGRAM_BOT_TOKEN=' "$DEPLOY_PATH/.env"; then
  echo "==> .env найден — запуск Xvfb и (пере)запуск cre-bot"
  sudo systemctl restart cre-xvfb.service
  sudo systemctl restart cre-bot.service
  sleep 5
  sudo systemctl is-active --quiet cre-xvfb.service && echo "OK: cre-xvfb active" || { echo "FAIL: cre-xvfb не активен"; sudo journalctl -u cre-xvfb.service -n 40 --no-pager; }
  sudo systemctl is-active --quiet cre-bot.service && echo "OK: cre-bot active" || { echo "FAIL: cre-bot не активен"; sudo journalctl -u cre-bot.service -n 40 --no-pager; }
else
  echo "==> .env отсутствует — сервис включён, но НЕ запущен. Запустится после первого деплоя из GitHub Actions (зальёт .env/proxies/sa_gheet)."
fi

echo "==> setup_server.sh DONE"
