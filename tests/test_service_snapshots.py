"""
Check that the saved bus feeds cover every project route.
"""
import sys
import zipfile
from pathlib import Path

import pytest

sys.path.append(str(Path(__file__).parent.parent / "scripts"))

from service_snapshots import FEEDS, SHUTTLES, _read  # noqa: E402

PROJECT_ROUTE_COUNT = 122


def test_feeds_have_trips_for_every_project_route():
    """Every one of the 122 Queens routes has trips in one of the FEEDS zips."""
    missing = [path.name for path in FEEDS.values() if not path.exists()]
    if missing:
        pytest.skip(f"raw feeds not present: {missing}")

    routes = set()
    for path in FEEDS.values():
        with zipfile.ZipFile(path) as zf:
            routes |= set(_read(zf, "trips.txt", usecols=["route_id"])["route_id"])
    queens = {r for r in routes if r.startswith("Q") and r not in SHUTTLES}

    assert len(queens) == PROJECT_ROUTE_COUNT
