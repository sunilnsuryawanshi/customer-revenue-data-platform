FROM apache/airflow:3.4.0-python3.12

# Install pinned uv without changing Airflow's Python environment.
COPY --from=ghcr.io/astral-sh/uv:0.13.9 /uv /uvx /usr/local/bin/

USER root
RUN mkdir -p /opt/airflow/project /opt/airflow/app-venv \
    && chown -R airflow:root /opt/airflow/project /opt/airflow/app-venv

USER airflow
WORKDIR /opt/airflow/project

# Build an isolated application environment using the existing project lock.
COPY --chown=airflow:root pyproject.toml uv.lock ./
ENV UV_PROJECT_ENVIRONMENT=/opt/airflow/app-venv
RUN uv sync --frozen --no-dev --no-install-project
