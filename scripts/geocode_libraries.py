"""
Geocode Queens Public Library branch addresses to their blockface points.

One-time script. Reads the QPL branch list (NYC Open Data kh3d-xhq7) from
data/raw/, drops branches excluded from the libraries layer, and sends each
remaining address to NYC Geoclient v2's /address endpoint (Geosupport function
1B), one request at a time with a short delay. The subscription key is read
from GEOCLIENT_API_KEY in .env and sent only in the Ocp-Apim-Subscription-Key
header.

The point used is the 1B blockface point: Geoclient's latitude and longitude
fields, which come from the 1E sub-function's spatial coordinates
(xCoordinate, yCoordinate). Per the Geosupport UPG (Appendix 3), Geosupport
prorates the address along the blockface's address range and sets the point
slightly off the street segment, on the side of the street where the address
is. The tax-lot centroid (latitudeInternalLabel, longitudeInternalLabel) is
not used.

A result is accepted only if the 1E sub-function succeeded (return code 00 or
01) and the result's BIN or BBL equals the source file's, so a nearby address
on the same street is never taken. Query forms are tried in order until one is
accepted: the house number as given, then with its hyphen removed (PAD lists
some Ridgewood addresses without it). Queries use borough=Queens and no ZIP,
because some source ZIPs differ from Geosupport's.

Geosupport returns blank coordinates on irregularly curved street segments
(reason code P). If an accepted result has blank coordinates, the script stops
without writing output and names the branch.

Writes data/derived/qpl_branches_geocoded_2026.csv. A branch with no accepted
result gets empty lat and lon. The source file's coordinates are rounded to
0.01 degrees, so they are used only as a sanity check (distance in meters).

Usage:
    python scripts/geocode_libraries.py
"""

import csv
import os
import sys
import time
from pathlib import Path

import requests
from dotenv import load_dotenv
from pyproj import Geod

# Constants
ROOT = Path(__file__).parent.parent
SOURCE = ROOT / "data" / "raw" / "nyc_qpl_branches_2026.csv"
OUTPUT = ROOT / "data" / "derived" / "qpl_branches_geocoded_2026.csv"
GEOCLIENT_URL = "https://api.nyc.gov/geoclient/v2/address"
EXCLUDED = {
    "Court Square": "under construction",
    "Far Rockaway Teen Library": "teens only",
}
EXPECTED_BRANCHES = 64
SUCCESS_CODES = {"00", "01"}
DELAY_SECONDS = 1
SECOND_LOOK_METERS = 800
FIELDS = ["branch", "address", "query_form", "house_number", "street", "lat",
          "lon", "side_of_street", "return_code_1e", "reason_code_1e",
          "message_1e", "return_code_1a", "reason_code_1a", "message_1a",
          "geoclient_bin", "geoclient_bbl", "source_bin", "source_bbl",
          "bin_match", "bbl_match", "source_lat_rounded",
          "source_lon_rounded", "dist_from_rounded_m", "second_look"]
GEOD = Geod(ellps="WGS84")


def query_forms(address: str) -> list:
    """
    Build the Geoclient query forms for one address, in the order to try them.

    Args:
        address: Source address, such as "20-12 Madison Street".

    Returns:
        List of (form name, house number, street) tuples. The "no_hyphen"
        form is included only if the house number has a hyphen.
    """
    number, _, street = address.strip().partition(" ")
    forms = [("as_given", number, street)]
    if "-" in number:
        forms.append(("no_hyphen", number.replace("-", ""), street))
    return forms


def is_accepted(result: dict, bin_: str, bbl: str) -> bool:
    """
    Decide whether a Geoclient /address result is the source branch's address.

    Args:
        result: The "address" object of a Geoclient response.
        bin_: Source file's BIN.
        bbl: Source file's BBL.

    Returns:
        True if the 1E sub-function succeeded and the result's BIN or BBL
        equals the source file's.
    """
    if result.get("returnCode1e") not in SUCCESS_CODES:
        return False
    return (result.get("buildingIdentificationNumber") == bin_.strip()
            or result.get("bbl") == bbl.strip())


def blockface_point(result: dict) -> tuple | None:
    """
    Return the blockface point of an accepted result.

    Args:
        result: The "address" object of a Geoclient response.

    Returns:
        (lat, lon) as floats, or None if Geosupport left them blank.
    """
    lat, lon = result.get("latitude"), result.get("longitude")
    if lat in (None, "") or lon in (None, ""):
        return None
    return float(lat), float(lon)


def geocode_row(branch: dict, result: dict | None, form: tuple) -> dict:
    """
    Build one output row from a branch and its accepted Geoclient result.

    Args:
        branch: Source row.
        result: Accepted "address" object, or None if no form was accepted.
        form: (form name, house number, street) of the accepted form, or of
            the last form tried.

    Returns:
        Dict keyed by FIELDS.
    """
    row = {key: "" for key in FIELDS}
    row.update({
        "branch": branch["Branch"], "address": branch["Address"],
        "query_form": form[0], "house_number": form[1], "street": form[2],
        "source_bin": branch["BIN"], "source_bbl": branch["BBL"],
        "source_lat_rounded": branch["Latitude"],
        "source_lon_rounded": branch["Longitude"],
        "second_look": True,
    })
    if result is None:
        return row
    lat, lon = blockface_point(result)
    _, _, dist = GEOD.inv(float(branch["Longitude"]), float(branch["Latitude"]),
                          lon, lat)
    row.update({
        "lat": lat, "lon": lon,
        "side_of_street": result.get("sideOfStreetIndicator", ""),
        "return_code_1e": result.get("returnCode1e", ""),
        "reason_code_1e": result.get("reasonCode1e", ""),
        "message_1e": result.get("message", ""),
        "return_code_1a": result.get("returnCode1a", ""),
        "reason_code_1a": result.get("reasonCode1a", ""),
        "message_1a": result.get("message2", ""),
        "geoclient_bin": result.get("buildingIdentificationNumber", ""),
        "geoclient_bbl": result.get("bbl", ""),
        "bin_match": result.get("buildingIdentificationNumber") == branch["BIN"].strip(),
        "bbl_match": result.get("bbl") == branch["BBL"].strip(),
        "dist_from_rounded_m": round(dist),
        "second_look": dist > SECOND_LOOK_METERS,
    })
    return row


def main() -> None:
    """Geocode every included branch and write the CSV."""
    load_dotenv(ROOT / ".env")
    headers = {"Ocp-Apim-Subscription-Key": os.environ["GEOCLIENT_API_KEY"]}
    with open(SOURCE, encoding="utf-8", newline="") as f:
        branches = [r for r in csv.DictReader(f) if r["Branch"] not in EXCLUDED]
    assert len(branches) == EXPECTED_BRANCHES, len(branches)

    rows = []
    for i, branch in enumerate(branches, 1):
        result = None
        for form in query_forms(branch["Address"]):
            response = requests.get(
                GEOCLIENT_URL, headers=headers, timeout=30,
                params={"houseNumber": form[1], "street": form[2],
                        "borough": "queens"})
            response.raise_for_status()
            time.sleep(DELAY_SECONDS)
            candidate = response.json()["address"]
            if is_accepted(candidate, branch["BIN"], branch["BBL"]):
                result = candidate
                break
        if result is not None and blockface_point(result) is None:
            sys.exit(f"Stopped: blank blockface coordinates for "
                     f"{branch['Branch']} ({branch['Address']}); reason code "
                     f"{result.get('reasonCode1e', '')!r}. No output written.")
        rows.append(geocode_row(branch, result, form))
        print(f"{i}/{len(branches)} {branch['Branch']}: "
              f"{'no BIN/BBL match' if result is None else form[0]}")

    with open(OUTPUT, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} rows to {OUTPUT}")


if __name__ == "__main__":
    main()
