FROM python:3.11-slim

WORKDIR /opt/project/orchestration/viz

# System deps (minimal)
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements for Streamlit app
COPY viz/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Copy the app code
COPY viz/ .

# DUCKDB_PATH will be passed via environment, but we set a default
ENV DUCKDB_PATH=/opt/project/batch_layer/data/ecommerce.duckdb

CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]