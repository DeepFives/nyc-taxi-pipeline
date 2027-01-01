set dotenv-load := true

year := "2026"
months := "1 2"
service := "yellow"

# Sync Python/dev environment and verify dbt can connect to PostgreSQL
setup:
    uv sync --dev
    cd dbt_project && uv run dbt debug --profiles-dir .

# Apply raw schema DDL from CLI (same SQL used in pgAdmin Query Tool & CI)
init-db:
    PGPASSWORD="$POSTGRES_PASSWORD" psql \
      -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
      -f sql/init_raw.sql

# Download and idempotently load NYC TLC data into raw schema
ingest:
    uv run python src/ingest_taxi_data.py --year {{year}} --months {{months}} --service {{service}}

# Build staging/mart models and run all dbt tests
transform:
    cd dbt_project && uv run dbt build --profiles-dir .

# Run full pipeline end-to-end
all: ingest transform

# Run local lint & format checks (same checks as CI)
lint:
    uv run ruff check .
    uv run ruff format --check .

# Generate dbt documentation artifacts
docs:
    cd dbt_project && uv run dbt docs generate --profiles-dir .

# Print raw vs staged row counts for handover notes
audit:
    PGPASSWORD="$POSTGRES_PASSWORD" psql \
      -h "$POSTGRES_HOST" -p "$POSTGRES_PORT" -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
      -c "WITH r AS (SELECT COUNT(*) AS raw_rows FROM raw.yellow_tripdata), \
               s AS (SELECT COUNT(*) AS staged_rows FROM staging.stg_yellow_tripdata) \
          SELECT raw_rows, staged_rows, raw_rows - staged_rows AS excluded_rows, \
                 ROUND(((raw_rows - staged_rows) * 100.0 / NULLIF(raw_rows, 0))::numeric, 2) AS excluded_pct \
          FROM r, s;"

# Remove dbt temporary artifacts
clean:
    rm -rf dbt_project/target dbt_project/logs dbt_project/dbt_packages

[confirm("Delete local downloaded files in data/raw/? Server DB tables remain untouched. (y/N)")]
clean-all: clean
    rm -rf data/raw/*
