# Toolchain image for the pipeline: Python 3.12 + Java (for Spark) + Postgres JDBC driver,
# with PySpark, dbt and Soda installed from uv.lock. Source code is bind-mounted, not copied.
FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl git \
    && rm -rf /var/lib/apt/lists/*

ARG PG_JDBC_VERSION=42.7.4
RUN curl -fsSL -o /opt/postgresql.jar \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar

COPY --from=ghcr.io/astral-sh/uv:0.13.6 /uv /bin/uv

# The venv lives outside /app so the bind mount doesn't hide it.
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/app/src \
    PYSPARK_SUBMIT_ARGS="--jars /opt/postgresql.jar pyspark-shell" \
    DBT_PROFILES_DIR=/app/dbt

WORKDIR /app
COPY pyproject.toml uv.lock ./
# The cache mount keeps uv's downloads and built wheels between builds, so a lockfile change
# only fetches what's new instead of everything (PySpark alone is a ~400 MB source build).
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-install-project
