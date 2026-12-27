"""Local timezone data; no network access."""
from pathlib import Path
from zoneinfo import ZoneInfo

def new_york():
    with (Path(__file__).resolve().parent / "America_New_York.tzif").open("rb") as f:
        return ZoneInfo.from_file(f, key="America/New_York")
