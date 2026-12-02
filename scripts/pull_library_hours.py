"""
Pull weekly opening hours for Queens Public Library branches.

One-time script. Reads the QPL branch list (NYC Open Data kh3d-xhq7) from
data/raw/, drops branches excluded from the libraries layer, and requests each
remaining branch's page (the file's Hours column) one at a time with a short
delay. Parses the page's weekly hours table and any branch alert (for example
"closed for renovations").

Writes one row per branch per day of the week to
data/raw/qpl_branch_hours_2026.csv. A branch whose page lists no hours table
still gets seven rows, with status "not_listed". A row is flagged when its
branch has an alert, its page lists no hours, the day has a comment or more
than one time slot, or the table has date-specific (holiday) rows. Flags are
for review only; this script does not decide membership.

Usage:
    python scripts/pull_library_hours.py
"""

import csv
import html
import re
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

# Constants
ROOT = Path(__file__).parent.parent
SOURCE = ROOT / "data" / "raw" / "nyc_qpl_branches_2026.csv"
OUTPUT = ROOT / "data" / "raw" / "qpl_branch_hours_2026.csv"
HOURS_COLUMN = "Hours (can be viewed via branch url)"
EXCLUDED = {
    "Court Square": "under construction",
    "Far Rockaway Teen Library": "teens only",
}
EXPECTED_BRANCHES = 64
DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday",
        "Saturday", "Sunday"]
DELAY_SECONDS = 2
HEADERS = {"User-Agent": "connecting-queens-research/1.0 (python-requests)"}
FIELDS = ["branch", "address", "day", "status", "open_time", "close_time",
          "slots_raw", "day_comment", "alert", "flag", "flag_reason",
          "source_url", "pulled_at_utc"]


def _text(fragment: str) -> str:
    """
    Strip tags from an HTML fragment and collapse whitespace.

    Args:
        fragment: HTML string.

    Returns:
        Plain text with single spaces.
    """
    plain = re.sub(r"<[^>]+>", " ", fragment)
    return " ".join(html.unescape(plain).split())


def _to_24h(clock: str) -> str:
    """
    Convert a time like "1:00 pm" to "13:00".

    Args:
        clock: Time string in h:mm am/pm form.

    Returns:
        Time string in HH:MM form.
    """
    return datetime.strptime(clock.strip().lower(), "%I:%M %p").strftime("%H:%M")


def parse_branch_page(page: str) -> dict:
    """
    Parse the hours table rows and branch alert from a QPL branch page.

    Args:
        page: Branch page HTML.

    Returns:
        Dict with "rows" (list of (label, slots, comment) tuples from the
        office-hours table, empty if the page has none) and "alert" (alert
        text, or an empty string).
    """
    rows = re.findall(
        r'office-hours__item-label">(.*?)</td>\s*'
        r'<td class="office-hours__item-slots">(.*?)</td>\s*'
        r'<td class="office-hours__item-comments">(.*?)</td>',
        page, re.S)
    rows = [(_text(label).rstrip(":"), _text(slots), _text(comment))
            for label, slots, comment in rows]
    alert = re.search(r'<p class="ldam">(.*?)</div>', page, re.S)
    return {"rows": rows, "alert": _text(alert.group(1)) if alert else ""}


def day_rows(branch: dict, parsed: dict, url: str, pulled_at: str) -> list:
    """
    Build the seven output rows (Monday to Sunday) for one branch.

    Args:
        branch: Source row with "Branch" and "Address".
        parsed: Output of parse_branch_page.
        url: Branch page URL.
        pulled_at: UTC timestamp of the request.

    Returns:
        List of seven dicts keyed by FIELDS.
    """
    by_day = {label: (slots, comment) for label, slots, comment in parsed["rows"]}
    extra_labels = [label for label in by_day if label not in DAYS]
    out = []
    for day in DAYS:
        reasons = []
        if parsed["alert"]:
            reasons.append("branch alert")
        if extra_labels:
            reasons.append("date-specific rows: " + "; ".join(extra_labels))
        slots, comment = by_day.get(day, ("", ""))
        open_time = close_time = ""
        if not parsed["rows"]:
            status = "not_listed"
            reasons.append("no hours table")
        elif day not in by_day:
            status = "not_listed"
            reasons.append("day missing from table")
        elif slots.lower() == "closed":
            status = "closed"
        else:
            spans = [s.split("/") for s in re.split(r",\s*", slots)]
            open_time = _to_24h(spans[0][0])
            close_time = _to_24h(spans[-1][1])
            status = "open"
            if len(spans) > 1:
                reasons.append("multiple slots")
        if comment:
            reasons.append("day comment")
        out.append({
            "branch": branch["Branch"], "address": branch["Address"],
            "day": day, "status": status, "open_time": open_time,
            "close_time": close_time, "slots_raw": slots,
            "day_comment": comment, "alert": parsed["alert"],
            "flag": bool(reasons), "flag_reason": "; ".join(reasons),
            "source_url": url, "pulled_at_utc": pulled_at,
        })
    return out


def main() -> None:
    """Pull hours for every included branch and write the CSV."""
    with open(SOURCE, encoding="utf-8", newline="") as f:
        branches = [r for r in csv.DictReader(f) if r["Branch"] not in EXCLUDED]
    assert len(branches) == EXPECTED_BRANCHES, len(branches)

    rows = []
    for i, branch in enumerate(branches, 1):
        url = branch[HOURS_COLUMN].strip()
        response = requests.get(url, headers=HEADERS, timeout=30)
        response.raise_for_status()
        pulled_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        rows.extend(day_rows(branch, parse_branch_page(response.text), url,
                             pulled_at))
        print(f"{i}/{len(branches)} {branch['Branch']}")
        time.sleep(DELAY_SECONDS)

    with open(OUTPUT, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} rows to {OUTPUT}")


if __name__ == "__main__":
    main()
