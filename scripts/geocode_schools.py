"""
Geocode Queens secondary school addresses to their blockface points.

One-time script. Takes the school list from load_candidate_schools() (NCES CCD)
and sends each address to NYC Geoclient v2's /address endpoint (Geosupport
function 1B), one request at a time with a short delay. The subscription key is
read from GEOCLIENT_API_KEY in .env and sent only in the
Ocp-Apim-Subscription-Key header.

The point used is the 1B blockface point (Geoclient's latitude and longitude
fields), as in geocode_libraries.py. The tax-lot centroid is not used.

Before querying, building and floor suffixes ("-BLDG 39", "-3RD FL") are
removed and the street is spelled out ("35TH AVE" becomes "35 AVENUE").
Queries use borough=Queens and no ZIP, so the returned ZIP is an independent
check. Query forms are tried in order until one is accepted: the house number
as given, then with its hyphen removed.

The source has no BIN or BBL, so a result is accepted only if all of these
hold: the 1E and 1A sub-functions both succeeded (return code 00 or 01), the
BBL borough code is 4 (Queens), the house number (ignoring hyphens), street
name, and ZIP agree with the source, and the point is inside the Queens
boundary. The one exception is REVIEWED_ZIPS: for those schools the ZIP must
equal the reviewed value instead, and every other check still applies. Their
source_zip and matched_zip columns show the difference.

Writes data/derived/queens_schools_geocoded_2026.csv, one row per school:
    accepted: every check passed; lat and lon are filled.
    review: Geoclient returned a point but a check failed; the point is in
        candidate_lat and candidate_lon, and review_reasons says why.
    failed: Geoclient returned no point.

Usage:
    python scripts/geocode_schools.py
"""

import csv
import os
import re
import sys
import time
from collections import Counter
from pathlib import Path

import geopandas as gpd
import requests
from dotenv import load_dotenv
from shapely.geometry import Point
from shapely.geometry.base import BaseGeometry

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))

from proximity import BOROUGH_BOUNDARIES  # noqa: E402
from service_layers.schools import load_candidate_schools  # noqa: E402

# Constants
OUTPUT = ROOT / "data" / "derived" / "queens_schools_geocoded_2026.csv"
GEOCLIENT_URL = "https://api.nyc.gov/geoclient/v2/address"
EXPECTED_SCHOOLS = 217
SUCCESS_CODES = {"00", "01"}
QUEENS_BOROUGH_CODE = "4"
DELAY_SECONDS = 1
# NCESSCH -> Geoclient's ZIP, for schools where only the source ZIP differed and
# the match was accepted on review (December 2026).
REVIEWED_ZIPS = {
    "360009902301": "11364",  # JHS 74, 61-15 Oceania St (source: 11361)
    "360010205948": "11102",  # YWLS Astoria, 23-15 Newtown Ave (source: 11105)
}
UNIT_SUFFIX = re.compile(
    r"[-\s]+(BLDG\s*\w+|\d+(ST|ND|RD|TH)\s+FL(OOR)?)\s*$")
ORDINAL = re.compile(r"\b(\d+)(ST|ND|RD|TH)\b")
STREET_TYPES = {
    "AVE": "AVENUE", "BLVD": "BOULEVARD", "DR": "DRIVE",
    "EXPW": "EXPRESSWAY", "PKWY": "PARKWAY", "PKY": "PARKWAY",
    "PL": "PLACE", "RD": "ROAD", "ST": "STREET",
}
FIELDS = ["ncessch", "school", "lea_name", "charter", "source_street",
          "source_city", "source_zip", "query_form", "house_number", "street",
          "status", "review_reasons", "lat", "lon", "candidate_lat",
          "candidate_lon", "matched_house_number", "matched_street",
          "matched_zip", "bbl_borough_code", "geoclient_bin", "geoclient_bbl",
          "side_of_street", "return_code_1e", "reason_code_1e", "message_1e",
          "return_code_1a", "reason_code_1a", "message_1a"]


def standardize_street(street: str) -> str:
    """
    Spell a street name the way Geosupport normalizes it.

    Args:
        street: Street name, such as "35TH AVE".

    Returns:
        Upper-case name with ordinal suffixes removed, single spaces, and the
        final street type spelled out, such as "35 AVENUE".
    """
    words = ORDINAL.sub(r"\1", street.upper()).split()
    if words:
        words[-1] = STREET_TYPES.get(words[-1], words[-1])
    return " ".join(words)


def query_forms(address: str) -> list:
    """
    Build the Geoclient query forms for one address, in the order to try them.

    Args:
        address: Source address, such as "74-03 COMMONWEALTH BLVD-BLDG 39".

    Returns:
        List of (form name, house number, street) tuples. The "no_hyphen"
        form is included only if the house number has a hyphen.
    """
    trimmed = UNIT_SUFFIX.sub("", address.strip().upper())
    number, _, street = trimmed.partition(" ")
    street = standardize_street(street)
    forms = [("as_given", number, street)]
    if "-" in number:
        forms.append(("no_hyphen", number.replace("-", ""), street))
    return forms


def failed_checks(result: dict, form: tuple, zip_code: str,
                  queens: BaseGeometry) -> list:
    """
    List the acceptance checks a Geoclient /address result fails.

    Args:
        result: The "address" object of a Geoclient response.
        form: (form name, house number, street) that was queried.
        zip_code: ZIP the result must have (the source file's, or the
            reviewed one).
        queens: Queens borough polygon in WGS84.

    Returns:
        List of reasons; empty if the result is accepted.
    """
    reasons = []
    for part in ("1e", "1a"):
        code = result.get(f"returnCode{part}")
        if code not in SUCCESS_CODES:
            reasons.append(f"{part.upper()} return code {code}")
    borough = result.get("bblBoroughCode")
    if borough != QUEENS_BOROUGH_CODE:
        reasons.append(f"BBL borough code {borough}")
    number = result.get("houseNumber") or ""
    if number.replace("-", "") != form[1].replace("-", ""):
        reasons.append(f"house number {number!r}")
    street = result.get("firstStreetNameNormalized") or ""
    if standardize_street(street) != form[2]:
        reasons.append(f"street {street!r}")
    if result.get("zipCode") != zip_code:
        reasons.append(f"ZIP {result.get('zipCode')}")
    point = blockface_point(result)
    if point is None:
        reasons.append("no coordinates")
    elif not queens.contains(Point(point[1], point[0])):
        reasons.append("point outside Queens")
    return reasons


def blockface_point(result: dict) -> tuple | None:
    """
    Return the blockface point of a result.

    Args:
        result: The "address" object of a Geoclient response.

    Returns:
        (lat, lon) as floats, or None if Geosupport left them blank.
    """
    lat, lon = result.get("latitude"), result.get("longitude")
    if lat in (None, "") or lon in (None, ""):
        return None
    return float(lat), float(lon)


def geocode_row(school: dict, result: dict, form: tuple,
                reasons: list) -> dict:
    """
    Build one output row from a school and its Geoclient result.

    Args:
        school: Source row.
        result: "address" object of the chosen response.
        form: (form name, house number, street) that produced it.
        reasons: Failed checks for that result.

    Returns:
        Dict keyed by FIELDS.
    """
    row = {key: "" for key in FIELDS}
    row.update({
        "ncessch": school["NCESSCH"], "school": school["SCH_NAME"],
        "lea_name": school["LEA_NAME"], "charter": school["CHARTER_TEXT"],
        "source_street": school["LSTREET1"], "source_city": school["LCITY"],
        "source_zip": school["LZIP"],
        "query_form": form[0], "house_number": form[1], "street": form[2],
        "review_reasons": "; ".join(reasons),
        "matched_house_number": result.get("houseNumber", ""),
        "matched_street": result.get("firstStreetNameNormalized", ""),
        "matched_zip": result.get("zipCode", ""),
        "bbl_borough_code": result.get("bblBoroughCode", ""),
        "geoclient_bin": result.get("buildingIdentificationNumber", ""),
        "geoclient_bbl": result.get("bbl", ""),
        "side_of_street": result.get("sideOfStreetIndicator", ""),
        "return_code_1e": result.get("returnCode1e", ""),
        "reason_code_1e": result.get("reasonCode1e", ""),
        "message_1e": result.get("message", ""),
        "return_code_1a": result.get("returnCode1a", ""),
        "reason_code_1a": result.get("reasonCode1a", ""),
        "message_1a": result.get("message2", ""),
    })
    point = blockface_point(result)
    if point is None:
        row["status"] = "failed"
    elif reasons:
        row["status"] = "review"
        row["candidate_lat"], row["candidate_lon"] = point
    else:
        row["status"] = "accepted"
        row["lat"], row["lon"] = point
    return row


def main() -> None:
    """Geocode every candidate school and write the CSV."""
    load_dotenv(ROOT / ".env")
    headers = {"Ocp-Apim-Subscription-Key": os.environ["GEOCLIENT_API_KEY"]}
    boroughs = gpd.read_file(BOROUGH_BOUNDARIES).to_crs("EPSG:4326")
    queens = boroughs[boroughs["boroname"] == "Queens"].geometry.union_all()
    schools = load_candidate_schools().to_dict("records")
    assert len(schools) == EXPECTED_SCHOOLS, len(schools)
    assert len({s["NCESSCH"] for s in schools}) == len(schools)

    rows = []
    for i, school in enumerate(schools, 1):
        attempts = []
        zip_code = REVIEWED_ZIPS.get(school["NCESSCH"], school["LZIP"])
        for form in query_forms(school["LSTREET1"]):
            response = requests.get(
                GEOCLIENT_URL, headers=headers, timeout=30,
                params={"houseNumber": form[1], "street": form[2],
                        "borough": "queens"})
            response.raise_for_status()
            time.sleep(DELAY_SECONDS)
            result = response.json()["address"]
            reasons = failed_checks(result, form, zip_code, queens)
            attempts.append((result, form, reasons))
            if not reasons:
                break
        # An accepted attempt, else the one with a point and fewest problems.
        result, form, reasons = min(
            attempts,
            key=lambda a: (blockface_point(a[0]) is None, len(a[2])))
        rows.append(geocode_row(school, result, form, reasons))
        print(f"{i}/{len(schools)} {school['SCH_NAME']}: "
              f"{rows[-1]['status']}")

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} rows to {OUTPUT}")
    print(Counter(row["status"] for row in rows))


if __name__ == "__main__":
    main()
