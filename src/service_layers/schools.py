import geopandas as gpd
import pandas as pd

from proximity import ROOT

CCD_SCHOOLS = ROOT / "data" / "raw" / "nces_ccd_schools_2025_26.csv"

GRADE_FLAGS = [f"G_{g}_OFFERED" for g in range(7, 13)]

CCD_COLUMNS = [
    "NCESSCH", "SCH_NAME", "LEA_NAME", "SCH_TYPE_TEXT", "CHARTER_TEXT",
    "SY_STATUS_TEXT", "GSHI", "LSTREET1", "LCITY", "LSTATE", "LZIP",
] + GRADE_FLAGS

OPEN_STATUSES = ["Open", "New", "Changed Boundary/Agency"]

QUEENS_ZIP_PREFIXES = ["111", "113", "114", "116"]
QUEENS_110_ZIPS = ["11004", "11005"]
PS993 = "360013504818" # The only public school in Queens in a border ZIP
                            # (11001) that serves grades 7 or up.
ROSE_M_SINGER = "360009806544" # Learning center in a Rikers Island jail; its
                               # students don't travel there by public transit.

def load_candidate_schools() -> pd.DataFrame:
    """
    Load all open public schools in Queens that serve any of grades 7-12 to a
    DataFrame.

    Read in all CCD schools into a DataFrame, then filter for those public
    schools in Queens by ZIP Code which are open (having a status as in
    OPEN_STATUSES) and serve any of grades 7-12, including PS 993, which
    lies in ZIP 11001, shared with Nassau County. The Rose M. Singer Center,
    on Rikers Island, is excluded.

    Returns:
        pd.DataFrame: one row per school with columns CCD_COLUMNS
    """

    schools = pd.read_csv(CCD_SCHOOLS, usecols = CCD_COLUMNS, dtype=str)
    in_queens = ((schools["LZIP"].str[:3].isin(QUEENS_ZIP_PREFIXES)) | (schools["LZIP"].isin(QUEENS_110_ZIPS))) | (schools["NCESSCH"] == PS993)
    is_secondary = (schools[GRADE_FLAGS] == "Yes").any(axis=1)
    is_open = (schools["SY_STATUS_TEXT"].isin(OPEN_STATUSES))
    is_excluded = schools["NCESSCH"] == ROSE_M_SINGER
    candidate_schools = schools[in_queens & is_open & is_secondary & ~is_excluded]
    return candidate_schools