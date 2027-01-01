#!/usr/bin/env python3
"""Download NYC TLC data and load idempotently into PostgreSQL."""

from __future__ import annotations

import argparse
import csv
import logging
import math
import os
import time
from pathlib import Path

import httpx
import psycopg
import pyarrow.parquet as pq

BASE_TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

REPO_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = REPO_ROOT / "data" / "raw"

# Target column in raw.yellow_tripdata -> lowercase Parquet source column name
YELLOW_COLUMN_MAP: dict[str, str] = {
    "vendor_id": "vendorid",
    "tpep_pickup_datetime": "tpep_pickup_datetime",
    "tpep_dropoff_datetime": "tpep_dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "ratecode_id": "ratecodeid",
    "store_and_fwd_flag": "store_and_fwd_flag",
    "pu_location_id": "pulocationid",
    "do_location_id": "dolocationid",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "extra": "extra",
    "mta_tax": "mta_tax",
    "tip_amount": "tip_amount",
    "tolls_amount": "tolls_amount",
    "improvement_surcharge": "improvement_surcharge",
    "total_amount": "total_amount",
    "congestion_surcharge": "congestion_surcharge",
    "airport_fee": "airport_fee",
    "cbd_congestion_fee": "cbd_congestion_fee",
}

TARGET_TRIP_COLS = list(YELLOW_COLUMN_MAP.keys())

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)


def get_connection() -> psycopg.Connection:
    """Connect to PostgreSQL using environment variables."""
    required = ["POSTGRES_HOST", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"]
    missing = [var for var in required if not os.environ.get(var)]
    if missing:
        raise OSError(
            f"Missing required environment variables: {', '.join(missing)}. "
            "Run via `just` (loads .env automatically) or source .env first."
        )

    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def verify_raw_tables(con: psycopg.Connection) -> None:
    """Fail loudly if sql/init_raw.sql has not been applied."""
    expected = {"taxi_zone_lookup", "yellow_tripdata"}
    with con.cursor() as cur:
        cur.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'raw'
            """
        )
        found = {row[0] for row in cur.fetchall()}

    missing = sorted(expected - found)
    if missing:
        raise RuntimeError(
            f"Missing raw table(s): {', '.join(missing)}. "
            "Run sql/init_raw.sql in pgAdmin Query Tool (or `just init-db`) first."
        )


def download_file(url: str, dest: Path, force: bool = False) -> str:
    """Stream download atomically to disk. Returns 'fetched' or 'skipped'."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0 and not force:
        logger.info("SKIPPED download (exists): %s", dest.name)
        return "skipped"

    tmp_path = dest.with_suffix(dest.suffix + ".tmp")
    logger.info("FETCHING %s", url)

    try:
        with httpx.stream("GET", url, follow_redirects=True, timeout=120.0) as response:
            response.raise_for_status()
            with tmp_path.open("wb") as handle:
                for chunk in response.iter_bytes(chunk_size=1024 * 1024):
                    handle.write(chunk)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise

    if tmp_path.stat().st_size == 0:
        tmp_path.unlink()
        raise ValueError(f"Downloaded file is empty: {url}")

    tmp_path.replace(dest)
    size_mb = dest.stat().st_size / (1024 * 1024)
    logger.info("FETCHED %s (%.1f MiB)", dest.name, size_mb)
    return "fetched"


def load_zone_lookup(con: psycopg.Connection, csv_path: Path) -> int:
    """Atomically truncate and reload raw.taxi_zone_lookup via COPY."""
    with con.transaction():
        with con.cursor() as cur:
            cur.execute("TRUNCATE TABLE raw.taxi_zone_lookup")
            with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
                reader = csv.DictReader(handle)
                with cur.copy(
                    "COPY raw.taxi_zone_lookup "
                    "(location_id, borough, zone, service_zone, source_file) "
                    "FROM STDIN"
                ) as copy:
                    for row in reader:
                        loc_id = int(row["LocationID"]) if row["LocationID"] else None
                        copy.write_row(
                            (
                                loc_id,
                                row["Borough"] or None,
                                row["Zone"] or None,
                                row["service_zone"] or None,
                                csv_path.name,
                            )
                        )
            cur.execute("SELECT COUNT(*) FROM raw.taxi_zone_lookup")
            result = cur.fetchone()
            count = int(result[0]) if result else 0

    logger.info("LOADED raw.taxi_zone_lookup: %d rows", count)
    return count


def _clean_value(value: object) -> object:
    """Convert float NaN values to SQL NULL (None)."""
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def load_trip_parquet(con: psycopg.Connection, parquet_path: Path, service: str) -> int:
    """Idempotently replace one monthly Parquet slice in raw.yellow_tripdata."""
    if service != "yellow":
        raise NotImplementedError(
            f"Only 'yellow' schema map is defined in this PoC (got {service!r})."
        )

    parquet_file = pq.ParquetFile(parquet_path)
    actual_cols = {name.lower(): name for name in parquet_file.schema_arrow.names}
    expected_sources = set(YELLOW_COLUMN_MAP.values())

    unexpected = sorted(set(actual_cols) - expected_sources)
    if unexpected:
        logger.warning(
            "Schema drift in %s — unmapped extra columns ignored: %s",
            parquet_path.name,
            ", ".join(unexpected),
        )

    missing_sources = sorted(expected_sources - set(actual_cols))
    if missing_sources:
        logger.warning(
            "Columns missing in %s — filling with NULL: %s",
            parquet_path.name,
            ", ".join(missing_sources),
        )

    columns_to_read = [
        actual_cols[src] for src in YELLOW_COLUMN_MAP.values() if src in actual_cols
    ]
    copy_cols = ", ".join([*TARGET_TRIP_COLS, "source_file"])
    copy_sql = f"COPY raw.yellow_tripdata ({copy_cols}) FROM STDIN"

    with con.transaction():
        with con.cursor() as cur:
            cur.execute(
                "DELETE FROM raw.yellow_tripdata WHERE source_file = %s",
                (parquet_path.name,),
            )
            with cur.copy(copy_sql) as copy:
                for batch in parquet_file.iter_batches(
                    batch_size=50_000, columns=columns_to_read
                ):
                    data = batch.to_pydict()
                    col_lists: list[list[object]] = []
                    for target in TARGET_TRIP_COLS:
                        source_key = YELLOW_COLUMN_MAP[target]
                        if source_key in actual_cols:
                            actual_name = actual_cols[source_key]
                            col_lists.append(
                                [_clean_value(v) for v in data[actual_name]]
                            )
                        else:
                            col_lists.append([None] * batch.num_rows)
                    col_lists.append([parquet_path.name] * batch.num_rows)

                    for row in zip(*col_lists, strict=True):
                        copy.write_row(row)

            cur.execute(
                "SELECT COUNT(*) FROM raw.yellow_tripdata WHERE source_file = %s",
                (parquet_path.name,),
            )
            result = cur.fetchone()
            row_count = int(result[0]) if result else 0

    logger.info(
        "LOADED raw.yellow_tripdata (%s): %d rows",
        parquet_path.name,
        row_count,
    )
    return row_count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download NYC TLC data and load idempotently into PostgreSQL."
    )
    parser.add_argument(
        "--year", type=int, required=True, help="4-digit year (e.g. 2026)"
    )
    parser.add_argument(
        "--months",
        type=int,
        nargs="+",
        required=True,
        choices=range(1, 13),
        metavar="MONTH",
        help="One or more month numbers (1-12)",
    )
    parser.add_argument(
        "--service",
        type=str,
        default="yellow",
        choices=["yellow"],
        help="Taxi service type (default: yellow)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-download files even if they already exist locally",
    )
    return parser.parse_args()


def main() -> None:
    start = time.perf_counter()
    args = parse_args()

    with get_connection() as con:
        verify_raw_tables(con)

        zone_path = RAW_DIR / "taxi_zone_lookup.csv"
        download_file(ZONE_LOOKUP_URL, zone_path, force=args.force)
        load_zone_lookup(con, zone_path)

        total_rows = 0
        for month in sorted(set(args.months)):
            file_name = f"{args.service}_tripdata_{args.year}-{month:02d}.parquet"
            url = f"{BASE_TRIP_URL}/{file_name}"
            local_path = RAW_DIR / file_name

            download_file(url, local_path, force=args.force)
            total_rows += load_trip_parquet(con, local_path, args.service)

    elapsed = time.perf_counter() - start
    logger.info(
        "DONE: loaded %d trip rows across %d month(s) into %s/%s in %.2fs",
        total_rows,
        len(set(args.months)),
        os.environ["POSTGRES_HOST"],
        os.environ["POSTGRES_DB"],
        elapsed,
    )


if __name__ == "__main__":
    main()
