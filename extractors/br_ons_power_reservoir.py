"""
Brazil ONS Power & Reservoir Backbone Extractor

ONS = Operador Nacional do Sistema Eletrico. Open data portal:
https://dados.ons.org.br/

Two CKAN datasets, both yearly CSV files served from S3:

  1) Energia Armazenada (EAR) by subsystem - daily stored hydro energy
     Dataset id: ear-diario-por-subsistema
     Fields: id_subsistema, nom_subsistema, ear_data, ear_max_subsistema,
             ear_verif_subsistema_mwmes, ear_verif_subsistema_percentual

  2) Carga de Energia Diaria - daily power demand by subsystem
     Dataset id: carga-energia
     Fields: id_subsistema, nom_subsistema, din_instante, val_cargaenergiamwmed

Why this matters: low EAR (reservoirs) -> high power prices -> sugar mills
swing toward ethanol -> less sugar exports. Ties into br_sugar_ethanol_production,
br_energy_prices, br_ethanol_prices_distributors.

Outputs:
  BR_ONS_RESERVOIR_DAILY.csv  Date, Subsystem, Subsystem_Code, EAR_Pct, EAR_MWmonth, EAR_Max_MWmonth
  BR_ONS_LOAD_DAILY.csv       Date, Subsystem, Subsystem_Code, Load_MWmed

History strategy:
  - First run / when CSV missing: pull all yearly files (2000+).
  - Subsequent runs: pull only the current year and the previous year (to catch
    late revisions), merge with existing CSV, dedupe on (Date, Subsystem_Code).
"""

import sys
import os
import io
import json
import logging
import time
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import quote

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Standard import header (per repo convention).
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from import_utils import get_api_key, save_dataset, get_datasets_dir  # noqa: E402,F401
sys.path.insert(0, str(__import__('pathlib').Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

CKAN_PACKAGE_URL = "https://dados.ons.org.br/api/3/action/package_show?id={pkg}"

EAR_PACKAGE = "ear-diario-por-subsistema"
LOAD_PACKAGE = "carga-energia"

EAR_OUT = "BR_ONS_RESERVOIR_DAILY.csv"
LOAD_OUT = "BR_ONS_LOAD_DAILY.csv"


def _build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=4,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "Mozilla/5.0 data-extratos/br_ons_power_reservoir"})
    return session


def _list_csv_resources(session: requests.Session, package_id: str) -> list:
    """Return [(year:int, url:str)] for all CSV resources in a CKAN package, sorted by year."""
    url = CKAN_PACKAGE_URL.format(pkg=quote(package_id, safe=""))
    resp = session.get(url, timeout=60)
    resp.raise_for_status()
    payload = resp.json()
    if not payload.get("success"):
        raise RuntimeError(f"CKAN package_show failed for {package_id}")
    out = []
    for r in payload["result"]["resources"]:
        if r.get("format", "").upper() != "CSV":
            continue
        # Resource name pattern: "<thing>-<YYYY>"
        name = r.get("name", "")
        year = None
        for tok in name.replace("_", "-").split("-"):
            if tok.isdigit() and len(tok) == 4 and 1900 < int(tok) < 2100:
                year = int(tok)
                break
        if year is None:
            # Fall back to URL substring search
            for tok in r["url"].replace("_", " ").replace(".", " ").split():
                if tok.isdigit() and len(tok) == 4 and 1900 < int(tok) < 2100:
                    year = int(tok)
                    break
        if year is None:
            continue
        out.append((year, r["url"]))
    out.sort()
    return out


def _fetch_csv(session: requests.Session, url: str) -> pd.DataFrame:
    """ONS CSVs are semicolon-delimited UTF-8."""
    for attempt in range(4):
        try:
            resp = session.get(url, timeout=120)
            resp.raise_for_status()
            return pd.read_csv(io.BytesIO(resp.content), sep=";", encoding="utf-8")
        except Exception as e:
            if attempt == 3:
                raise
            wait = 2 ** attempt
            logger.warning(f"Retry {attempt+1} for {url}: {e} (sleep {wait}s)")
            time.sleep(wait)


def _existing_years(filename: str) -> set:
    path = get_datasets_dir() / filename
    if not path.exists():
        return set()
    try:
        df = pd.read_csv(path, usecols=["Date"])
        years = pd.to_datetime(df["Date"], errors="coerce").dt.year.dropna().astype(int).unique()
        return set(years.tolist())
    except Exception as e:
        logger.warning(f"Could not read existing years from {filename}: {e}")
        return set()


def _years_to_fetch(all_years, existing_years) -> list:
    """Decide which yearly files to download.

    - If nothing on disk: pull everything.
    - Else: pull current year + previous year (revisions), plus any year not on
      disk (catch up gaps).
    """
    if not existing_years:
        return [y for (y, _) in all_years]
    current = datetime.today().year
    must = {current, current - 1}
    on_disk = set(existing_years)
    available = {y for (y, _) in all_years}
    missing = available - on_disk
    return sorted(must | missing)


def _merge_with_existing(filename: str, new_df: pd.DataFrame, dedupe_cols) -> pd.DataFrame:
    path = get_datasets_dir() / filename
    if not path.exists() or new_df.empty:
        return new_df
    try:
        old = pd.read_csv(path)
        old["Date"] = pd.to_datetime(old["Date"], errors="coerce")
        old = old.dropna(subset=["Date"])
        combined = pd.concat([old, new_df], ignore_index=True)
        combined = (
            combined.sort_values("Date")
            .drop_duplicates(subset=dedupe_cols, keep="last")
            .sort_values(dedupe_cols)
            .reset_index(drop=True)
        )
        return combined
    except Exception as e:
        logger.warning(f"Could not merge {filename}: {e}. Returning fresh frame only.")
        return new_df


def _process_ear(raw: pd.DataFrame) -> pd.DataFrame:
    """Normalize an EAR yearly CSV."""
    rename = {
        "id_subsistema": "Subsystem_Code",
        "nom_subsistema": "Subsystem",
        "ear_data": "Date",
        "ear_max_subsistema": "EAR_Max_MWmonth",
        "ear_verif_subsistema_mwmes": "EAR_MWmonth",
        "ear_verif_subsistema_percentual": "EAR_Pct",
    }
    df = raw.rename(columns=rename)
    if "Date" not in df.columns:
        raise ValueError(f"EAR file missing date column. Columns: {list(raw.columns)}")
    df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
    df = df.dropna(subset=["Date", "Subsystem_Code"])
    for col in ["EAR_Pct", "EAR_MWmonth", "EAR_Max_MWmonth"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    keep = ["Date", "Subsystem", "Subsystem_Code", "EAR_Pct", "EAR_MWmonth", "EAR_Max_MWmonth"]
    keep = [c for c in keep if c in df.columns]
    return df[keep]


def _process_load(raw: pd.DataFrame) -> pd.DataFrame:
    """Normalize a Carga yearly CSV."""
    rename = {
        "id_subsistema": "Subsystem_Code",
        "nom_subsistema": "Subsystem",
        "din_instante": "Date",
        "val_cargaenergiamwmed": "Load_MWmed",
    }
    df = raw.rename(columns=rename)
    if "Date" not in df.columns:
        raise ValueError(f"Carga file missing date column. Columns: {list(raw.columns)}")
    df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
    df = df.dropna(subset=["Date", "Subsystem_Code"])
    if "Load_MWmed" in df.columns:
        df["Load_MWmed"] = pd.to_numeric(df["Load_MWmed"], errors="coerce")
    return df[["Date", "Subsystem", "Subsystem_Code", "Load_MWmed"]]


def _pull_dataset(session, package_id: str, processor, out_filename: str,
                   max_workers: int = 4) -> pd.DataFrame:
    logger.info(f"Listing CKAN resources for '{package_id}'...")
    resources = _list_csv_resources(session, package_id)
    if not resources:
        raise RuntimeError(f"No CSV resources found for {package_id}")
    logger.info(f"Found {len(resources)} CSV files ({resources[0][0]}-{resources[-1][0]})")

    on_disk = _existing_years(out_filename)
    targets = _years_to_fetch(resources, on_disk)
    todo = [(y, u) for (y, u) in resources if y in set(targets)]
    logger.info(
        f"{out_filename}: {len(on_disk)} years on disk, "
        f"fetching {len(todo)} year files: {sorted({y for y,_ in todo})}"
    )

    frames = []
    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futures = {ex.submit(_fetch_csv, session, url): (year, url) for (year, url) in todo}
        for fut in as_completed(futures):
            year, url = futures[fut]
            try:
                raw = fut.result()
                df = processor(raw)
                logger.info(f"  {year}: {len(df)} rows")
                frames.append(df)
            except Exception as e:
                logger.error(f"  {year} ({url}) failed: {e}")
    if not frames:
        logger.warning(f"No new frames pulled for {package_id}")
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def run():
    """Entry point."""
    with track_run("br_ons_power_reservoir") as stats:
        t0 = datetime.now()
        logger.info("Starting ONS power & reservoir extraction")
        session = _build_session()

        # 1) Reservoir / EAR
        ear_new = _pull_dataset(session, EAR_PACKAGE, _process_ear, EAR_OUT)
        ear_full = _merge_with_existing(EAR_OUT, ear_new, dedupe_cols=["Date", "Subsystem_Code"])
        if not ear_full.empty:
            ear_full = ear_full.copy()
            ear_full["Date"] = pd.to_datetime(ear_full["Date"]).dt.strftime("%Y-%m-%d")
            save_dataset(ear_full, EAR_OUT, index=False)
            logger.info(f"Saved {EAR_OUT} ({len(ear_full)} rows, "
                        f"{ear_full['Subsystem_Code'].nunique()} subsystems)")

        # 2) Load
        load_new = _pull_dataset(session, LOAD_PACKAGE, _process_load, LOAD_OUT)
        load_full = _merge_with_existing(LOAD_OUT, load_new, dedupe_cols=["Date", "Subsystem_Code"])
        if not load_full.empty:
            load_full = load_full.copy()
            load_full["Date"] = pd.to_datetime(load_full["Date"]).dt.strftime("%Y-%m-%d")
            save_dataset(load_full, LOAD_OUT, index=False)
            logger.info(f"Saved {LOAD_OUT} ({len(load_full)} rows, "
                        f"{load_full['Subsystem_Code'].nunique()} subsystems)")

        # Offline compatibility: one series per subsystem per metric.
        try:
            if not ear_new.empty:
                tmp = ear_new.copy()
                tmp["Date"] = pd.to_datetime(tmp["Date"])
                for sub_code, g in tmp.groupby("Subsystem_Code"):
                    if "EAR_Pct" in g.columns:
                        sid = f"BR_ONS_EAR_PCT_{sub_code}"
                        payload = g[["Date", "EAR_Pct"]].rename(
                            columns={"Date": "date", "EAR_Pct": "value"}
                        ).dropna(subset=["value"])
                        if not payload.empty:
                            r = record_series(payload, series_id=sid, run_id=stats["run_id"])
                            stats["rows_written"] += r.rows_written
                            stats["rows_added"]   += r.rows_added
                            stats["rows_revised"] += r.rows_revised
            if not load_new.empty:
                tmp = load_new.copy()
                tmp["Date"] = pd.to_datetime(tmp["Date"])
                for sub_code, g in tmp.groupby("Subsystem_Code"):
                    sid = f"BR_ONS_LOAD_MWMED_{sub_code}"
                    payload = g[["Date", "Load_MWmed"]].rename(
                        columns={"Date": "date", "Load_MWmed": "value"}
                    ).dropna(subset=["value"])
                    if not payload.empty:
                        r = record_series(payload, series_id=sid, run_id=stats["run_id"])
                        stats["rows_written"] += r.rows_written
                        stats["rows_added"]   += r.rows_added
                        stats["rows_revised"] += r.rows_revised
        except Exception as e:
            logger.warning(f"Offline compatibility hook step skipped: {e}")

        elapsed = (datetime.now() - t0).total_seconds()
        logger.info(f"Done in {elapsed:.1f}s")


if __name__ == "__main__":
    run()
