#!/usr/bin/env python3
"""Launch run_bot_local.py from the project dir with search-trace flags on."""
import os
import sys
import runpy

PROJ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(PROJ)
sys.path.insert(0, PROJ)

# Trace spoiler disabled: it inflates the message and its non-tag-aware 3900-char
# truncation can cut an <a> tag -> Telegram "Unclosed start tag" -> bot shows an
# error instead of the result. Production runs trace off; the bot log carries the
# full search funnel for the "why" report. Keep per-analog source debug (small).
os.environ["SHOW_SEARCH_TRACE"] = "false"
os.environ["ANALOG_SOURCE_DEBUG_ENABLED"] = "true"

runpy.run_path(os.path.join(PROJ, "run_bot_local.py"), run_name="__main__")
