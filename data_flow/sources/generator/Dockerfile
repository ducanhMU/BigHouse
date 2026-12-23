# Generator GlobalMart (data_design/07). Image gốc ghim ở .env: GENERATOR_PYTHON_IMAGE
ARG PYTHON_IMAGE=python:3.12.16-slim-trixie
FROM ${PYTHON_IMAGE}
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    GEN_STATE=/state GEN_SEEDS=/seeds GEN_CONFIG=/app/config.yaml
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY config.yaml ./
COPY sinh ./sinh
RUN useradd -u 1000 -m gen && mkdir -p /state && chown gen /state
USER gen
VOLUME /state
ENTRYPOINT ["python", "-m", "sinh"]
CMD ["live-shop"]
