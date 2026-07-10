#!/usr/bin/env bash
# run_all_tests.sh — видимый прогон всего unit-сьюта (без e2e) + сводная таблица.
#
# pytest tests/ --ignore=tests/e2e, вывод пишется в reports/unit_<ts>.log,
# после — сводная таблица pass/fail/skip по test-файлам.
# Exit code = exit code pytest (для Deploy Gate / CI: 0 если всё зелёное).
#
# Прочие слои тестирования (см. docs/testing_harness.md):
#   L1 analogs по адресам:    ./ci-venv/bin/python scripts/run_address_regression.py --telegram
#   L3 прокси:                ./ci-venv/bin/python scripts/check_proxies.py
#   L2 E2E Telegram (Telethon): ci-venv/bin/python -m pytest tests/e2e -m e2e -v -s
#                              (нужен запущенный бот: python run_bot_local.py)
set -uo pipefail

PROJ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJ"
PY="./ci-venv/bin/python"
REPORTS="$PROJ/reports"
mkdir -p "$REPORTS"
TS="$(date +%Y-%m-%d_%H-%M-%S)"
LOG="$REPORTS/unit_${TS}.log"

echo "🚀 Unit-сьют (без e2e) — $TS"
echo "   лог: $LOG"
echo "   L1 analogs:  $PY scripts/run_address_regression.py --telegram"
echo "   L3 прокси:   $PY scripts/check_proxies.py"
echo "   L2 e2e:      $PY -m pytest tests/e2e -m e2e -v -s   (нужен python run_bot_local.py)"
echo "=================================================================="

# Прогон; -v чтобы получить построчный PASSED/FAILED для разбора по файлам.
# Сохраняем именно exit code pytest (PIPESTATUS[0]), а не tee/sort.
"$PY" -m pytest tests/ --ignore=tests/e2e -v 2>&1 | tee "$LOG" >/dev/null
PY_RC=${PIPESTATUS[0]}

echo
echo "📊 Сводка по test-файлам (pass / fail / skip):"
echo "------------------------------------------------------------------"
printf "%-46s %6s %6s %6s\n" "файл" "pass" "fail" "skip"
echo "------------------------------------------------------------------"
# Данные по файлам — сортируем; TOTAL — отдельным проходом, чтобы не зависеть от локали.
awk '
  /^tests\/.*::.*(PASSED|FAILED|SKIPPED|ERROR|XFAIL|XPASS)/ {
    line=$0; p=index(line," ["); if(p>0) line=substr(line,1,p-1)
    n=split(line,a," "); status=a[n]
    path=a[1]; sub(/::.*/,"",path); f=path
    if(status=="PASSED"||status=="XPASSED") pass[f]++
    else if(status=="FAILED"||status=="ERROR") fail[f]++
    else if(status=="SKIPPED") skip[f]++
    files[f]=1
  }
  END{ for(f in files){ p=pass[f]+0; ff=fail[f]+0; s=skip[f]+0; printf "%-46s %6d %6d %6d\n",f,p,ff,s } }
' "$LOG" | sort
awk '
  /^tests\/.*::.*(PASSED|FAILED|SKIPPED|ERROR|XFAIL|XPASS)/ {
    line=$0; p=index(line," ["); if(p>0) line=substr(line,1,p-1)
    n=split(line,a," "); status=a[n]
    if(status=="PASSED"||status=="XPASSED") tp++
    else if(status=="FAILED"||status=="ERROR") tf++
    else if(status=="SKIPPED") ts++
  }
  END{ printf "%-46s %6d %6d %6d\n","TOTAL",tp+0,tf+0,ts+0 }
' "$LOG"
echo "------------------------------------------------------------------"
echo "   (xfail не показан отдельно; подробности: $LOG)"

# Финальная строка pytest из лога
echo
grep -E "passed|failed|error|skipped" "$LOG" | tail -1 || true

exit "$PY_RC"