# nyc-taxi-pipeline

Local-development / remote-PostgreSQL PoC pipeline ingesting NYC TLC Yellow Taxi Parquet files and zone lookups into PostgreSQL 17 and transforming them with dbt.

## Prerequisites (Fedora)

```bash
sudo dnf install -y git curl postgresql just
curl -LsSf https://astral.sh/uv/install.sh | sh
```

## Quickstart

1. `cp .env.example .env` and fill in your PostgreSQL host and `de_user` password.
2. `uv python install 3.12 && just setup`
3. `uv run pre-commit install`
4. Apply `sql/init_raw.sql` via pgAdmin Query Tool (connected as `de_user`) or `just init-db`.
5. `just all`
6. `just audit`

## Common Commands

- `just ingest` — download and idempotently load configured months into `raw`
- `just transform` — run `dbt build` (models + tests)
- `just lint` — run `ruff check` and `ruff format --check`
- `just docs` — generate dbt docs artifacts

## Filtering Rules (`staging.stg_yellow_tripdata`)

Excludes rows with `passenger_count <= 0` or null (including null-passenger Flex Fare trips, `payment_type = 0`), `trip_distance_miles <= 0`, `total_amount_usd < 0`, drop-off before pick-up, or pick-up dates outside the file's month. Deduplicates deterministically by MD5 `trip_id`.
