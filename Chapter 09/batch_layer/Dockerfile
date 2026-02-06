FROM python:3.11-slim

# small base deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential ca-certificates jq curl && \
    rm -rf /var/lib/apt/lists/*

# dbt 1.7 stack (core 1.7.9 + duckdb adapter 1.7.5) and protobuf pin
RUN pip install --no-cache-dir \
    "dbt-core==1.7.9" \
    "dbt-duckdb==1.7.5" \
    "protobuf>=4.25,<5"

WORKDIR /opt/project