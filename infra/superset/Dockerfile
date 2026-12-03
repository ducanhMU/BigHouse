# Superset + driver Trino và PostgreSQL
ARG SUPERSET_BASE_IMAGE=apache/superset:6.1.0
FROM ${SUPERSET_BASE_IMAGE}
USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache "psycopg2-binary" "trino[sqlalchemy]"
USER superset
