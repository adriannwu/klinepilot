"""Paths shared by the dashboard and its command-line jobs."""

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
_configured_data = os.getenv("KLINEPILOT_DATA_DIR") or os.getenv("ORBIT_KLINE_DATA") or "data"
DATA_DIR = (BASE_DIR / Path(_configured_data).expanduser()).resolve()
