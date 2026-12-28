"""Environment configuration for BigHouse Chat and read-only lakehouse connectors."""

from dataclasses import dataclass
import os


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _env_bool(name: str, default: bool = False) -> bool:
    raw = _env(name)
    if not raw:
        return default
    return raw.lower() in {"1", "true", "yes", "on"}


def _env_float(name: str, default: float) -> float:
    raw = _env(name)
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_int(name: str, default: int) -> int:
    raw = _env(name)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


@dataclass(frozen=True)
class Settings:
    gemini_api_key: str
    gemini_chat_model: str
    http_timeout_seconds: float

    # OpenMetadata (Catalog Agent — serving-catalog-bot, read-only)
    openmetadata_url: str
    openmetadata_token: str
    lakehouse_trino_service: str

    # Elasticsearch (Ops Agent — serving_ops, read-only logs-docker-*)
    elasticsearch_url: str
    es_user: str
    es_password: str
    es_logs_index: str

    # Airflow REST API v2 (Ops Agent — serving_ops, Viewer)
    airflow_url: str
    airflow_user: str
    airflow_password: str

    # Trino catalog ops (Ops Agent — serving_ops, SELECT ops)
    trino_host: str
    trino_port: int
    trino_user: str
    trino_password: str
    trino_verify_ssl: bool

    @property
    def openmetadata_configured(self) -> bool:
        return bool(self.openmetadata_url and self.openmetadata_token)

    @property
    def elasticsearch_configured(self) -> bool:
        return bool(self.elasticsearch_url and self.es_user and self.es_password)

    @property
    def airflow_configured(self) -> bool:
        return bool(self.airflow_url and self.airflow_user and self.airflow_password)

    @property
    def trino_ops_configured(self) -> bool:
        return bool(self.trino_host and self.trino_user and self.trino_password)

    @property
    def catalog_enabled(self) -> bool:
        return self.openmetadata_configured

    @property
    def ops_enabled(self) -> bool:
        return any((self.elasticsearch_configured, self.airflow_configured, self.trino_ops_configured))

    @property
    def default_mode(self) -> str:
        if self.catalog_enabled or self.ops_enabled:
            return "auto"
        return "chat_only"

    def connector_status(self) -> dict[str, bool]:
        return {
            "openmetadata": self.openmetadata_configured,
            "elasticsearch": self.elasticsearch_configured,
            "airflow": self.airflow_configured,
            "trino_ops": self.trino_ops_configured,
        }


def load_settings() -> Settings:
    om_token = _env("OPENMETADATA_SERVING_BOT_TOKEN")
    om_url = _env("OPENMETADATA_URL") or _env("OPENMETADATA_SERVER_URL")
    if om_token and not om_url:
        om_url = "http://openmetadata:8585"

    es_pass = _env("ES_SERVING_OPS_PASSWORD")
    es_url = _env("ELASTICSEARCH_URL")
    if es_pass and not es_url:
        es_url = "http://elasticsearch:9200"

    af_pass = _env("AIRFLOW_SERVING_OPS_PASSWORD")
    af_url = _env("AIRFLOW_URL")
    if af_pass and not af_url:
        af_url = "http://airflow-apiserver:8080"

    trino_ops_pass = _env("TRINO_SERVING_OPS_PASSWORD")
    trino_host = _env("TRINO_HOST")
    if trino_ops_pass and not trino_host:
        trino_host = "trino"

    return Settings(
        gemini_api_key=_env("GEMINI_API_KEY"),
        gemini_chat_model=_env("GEMINI_CHAT_MODEL"),
        http_timeout_seconds=_env_float("HTTP_TIMEOUT_SECONDS", 10.0),
        openmetadata_url=om_url.rstrip("/"),
        openmetadata_token=om_token,
        lakehouse_trino_service=_env("LAKEHOUSE_TRINO_SERVICE", "lakehouse_trino"),
        elasticsearch_url=es_url.rstrip("/"),
        es_user=_env("ES_SERVING_OPS_USER", "serving_ops"),
        es_password=es_pass,
        es_logs_index=_env("ES_LOGS_INDEX", "logs-docker-*"),
        airflow_url=af_url.rstrip("/"),
        airflow_user=_env("AIRFLOW_SERVING_OPS_USER", "serving_ops"),
        airflow_password=af_pass,
        trino_host=trino_host,
        trino_port=_env_int("TRINO_PORT", 8443),
        trino_user=_env("TRINO_SERVING_OPS_USER", "serving_ops"),
        trino_password=trino_ops_pass,
        trino_verify_ssl=_env_bool("TRINO_VERIFY_SSL", False),
    )
