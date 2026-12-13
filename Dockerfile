FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    SHOPELT_DB=/data/warehouse.duckdb DAGSTER_HOME=/data/dagster

RUN useradd --create-home --uid 10001 shopelt && mkdir -p /data/dagster && chown -R shopelt /data
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY dbt ./dbt
# The dbt project is located relative to the package; keep it next to /app and point at it.
ENV SHOPELT_DBT_DIR=/app/dbt
RUN pip install ".[ui]" && chown -R shopelt /app/dbt

USER shopelt
VOLUME ["/data"]
EXPOSE 3000 8750
ENTRYPOINT ["shopelt"]
CMD ["--help"]
