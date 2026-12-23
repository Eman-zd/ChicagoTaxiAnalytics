from pathlib import Path
import os
import re

DATABASE = "chicago_taxi_final"
PORT = int(os.getenv("TAXI_FINAL_PORT", "27017"))
if not 1 <= PORT <= 65535:
    raise ValueError("Invalid MongoDB port")
URI = f"mongodb://localhost:{PORT}"
PROJECT = Path(__file__).resolve().parents[1]
SAVED = "live_demo_final_10k_01"
RUN = os.getenv("TAXI_LIVE_RUN", SAVED)
if RUN != SAVED and not re.fullmatch(r"live_demo_(show|check)_[A-Za-z0-9_-]{1,28}", RUN):
    raise ValueError("Invalid TAXI_LIVE_RUN")
VALIDATION = RUN.startswith("live_demo_check_")
TARGET = 1000 if VALIDATION else 10000
COLLECTIONS = ((RUN + "_demand", RUN + "_rejected") if VALIDATION
               else ("live_demo_demand_metrics", "live_demo_rejected_trips"))
ROOT = PROJECT / "runtime" / DATABASE / f"mongo-{PORT}" / "taxi-trips-benchmark" / "live_demo"
PROGRESS = PROJECT / "results" / "archived_checkpoints" if RUN == SAVED else ROOT
