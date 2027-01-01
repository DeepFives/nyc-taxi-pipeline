# nyc-taxi-pipeline

Local-development / remote-PostgreSQL PoC pipeline ingesting NYC TLC Yellow Taxi Parquet files and zone lookups into PostgreSQL 17 and transforming them with dbt.

## Prerequisites (Fedora)

```bash
sudo dnf install -y git curl postgresql just
curl -LsSf [https://astral.sh/uv/install.sh](https://astral.sh/uv/install.sh) | sh
