"""Environment configuration for BigHouse Chat and all read-only lakehouse connectors."""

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
    gemini_embed_model: str
    http_timeout_seconds: float
    enable_user_rbac: bool

    # Data Agent — Trino iceberg.gold (serving_user, SELECT gold)
    trino_host: str
    trino_port: int
    trino_verify_ssl: bool
    trino_gold_user: str
    trino_gold_password: str

    # Data Agent — Superset API (serving_user, Gamma)
    superset_url: str
    superset_user: str
    superset_password: str

    # Catalog Agent — OpenMetadata (serving-catalog-bot, read-only)
    openmetadata_url: str
    openmetadata_token: str
    lakehouse_trino_service: str

    # Ops Agent — Prometheus (internal network, read-only)
    prometheus_url: str

    # Ops Agent — Elasticsearch (serving_ops, read-only logs-docker-*)
    elasticsearch_url: str
    es_user: str
    es_password: str
    es_logs_index: str

    # Ops Agent — Airflow REST API v2 (serving_ops, Viewer)
    airflow_url: str
    airflow_user: str
    airflow_password: str

    # Ops Agent — Trino catalog ops (serving_ops, SELECT ops)
    trino_ops_user: str
    trino_ops_password: str

    # Shared — PostgreSQL serving (pgvector RAG + audit)
    pg_host: str
    pg_port: int
    pg_user: str
    pg_password: str
    pg_db: str

    # Shared — Redis DB 2 (metadata cache)
    redis_host: str
    redis_port: int
    redis_db: int

    @property
    def trino_gold_configured(self) -> bool:
        return bool(self.trino_host and self.trino_gold_user and self.trino_gold_password)

    @property
    def superset_configured(self) -> bool:
        return bool(self.superset_url and self.superset_user and self.superset_password)

    @property
    def openmetadata_configured(self) -> bool:
        return bool(self.openmetadata_url and self.openmetadata_token)

    @property
    def prometheus_configured(self) -> bool:
        return bool(self.prometheus_url)

    @property
    def elasticsearch_configured(self) -> bool:
        return bool(self.elasticsearch_url and self.es_user and self.es_password)

    @property
    def airflow_configured(self) -> bool:
        return bool(self.airflow_url and self.airflow_user and self.airflow_password)

    @property
    def trino_ops_configured(self) -> bool:
        return bool(self.trino_host and self.trino_ops_user and self.trino_ops_password)

    @property
    def pg_rag_configured(self) -> bool:
        return bool(self.pg_host and self.pg_user and self.pg_password and self.pg_db)

    @property
    def redis_configured(self) -> bool:
        return bool(self.redis_host)

    @property
    def data_enabled(self) -> bool:
        return self.trino_gold_configured or self.superset_configured or self.pg_rag_configured

    @property
    def catalog_enabled(self) -> bool:
        return self.openmetadata_configured

    @property
    def ops_enabled(self) -> bool:
        return any(
            (
                self.prometheus_configured,
                self.elasticsearch_configured,
                self.airflow_configured,
                self.trino_ops_configured,
            )
        )

    @property
    def default_mode(self) -> str:
        if self.data_enabled or self.catalog_enabled or self.ops_enabled:
            return "auto"
        return "chat_only"

    def connector_status(self) -> dict[str, bool]:
        return {
            "trino_gold": self.trino_gold_configured,
            "superset": self.superset_configured,
            "openmetadata": self.openmetadata_configured,
            "prometheus": self.prometheus_configured,
            "elasticsearch": self.elasticsearch_configured,
            "airflow": self.airflow_configured,
            "trino_ops": self.trino_ops_configured,
            "pgvector": self.pg_rag_configured,
        }


def load_settings() -> Settings:
    trino_gold_pass = _env("TRINO_SERVING_USER_PASSWORD")
    trino_ops_pass = _env("TRINO_SERVING_OPS_PASSWORD")
    trino_host = _env("TRINO_HOST")
    if (trino_gold_pass or trino_ops_pass) and not trino_host:
        trino_host = "trino"

    superset_pass = _env("SUPERSET_SERVING_USER_PASSWORD")
    superset_url = _env("SUPERSET_URL")
    if superset_pass and not superset_url:
        superset_url = "http://superset:8088"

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

    pg_pass = _env("PG_SERVING_PASSWORD") or _env("POSTGRES_PASSWORD")
    pg_host = _env("POSTGRES_HOST")
    if pg_pass and not pg_host:
        pg_host = "postgres"

    return Settings(
        gemini_api_key=_env("GEMINI_API_KEY"),
        gemini_chat_model=_env("GEMINI_CHAT_MODEL"),
        gemini_embed_model=_env("GEMINI_EMBED_MODEL", "gemini-embedding-001"),
        http_timeout_seconds=_env_float("HTTP_TIMEOUT_SECONDS", 10.0),
        enable_user_rbac=_env_bool("ENABLE_USER_RBAC", False),
        trino_host=trino_host,
        trino_port=_env_int("TRINO_PORT", 8443),
        trino_verify_ssl=_env_bool("TRINO_VERIFY_SSL", False),
        trino_gold_user=_env("TRINO_SERVING_USER", "serving_user"),
        trino_gold_password=trino_gold_pass,
        superset_url=superset_url.rstrip("/"),
        superset_user=_env("SUPERSET_SERVING_USER", "serving_user"),
        superset_password=superset_pass,
        openmetadata_url=om_url.rstrip("/"),
        openmetadata_token=om_token,
        lakehouse_trino_service=_env("LAKEHOUSE_TRINO_SERVICE", "lakehouse_trino"),
        prometheus_url=_env("PROMETHEUS_URL").rstrip("/"),
        elasticsearch_url=es_url.rstrip("/"),
        es_user=_env("ES_SERVING_OPS_USER", "serving_ops"),
        es_password=es_pass,
        es_logs_index=_env("ES_LOGS_INDEX", "logs-docker-*"),
        airflow_url=af_url.rstrip("/"),
        airflow_user=_env("AIRFLOW_SERVING_OPS_USER", "serving_ops"),
        airflow_password=af_pass,
        trino_ops_user=_env("TRINO_SERVING_OPS_USER", "serving_ops"),
        trino_ops_password=trino_ops_pass,
        pg_host=pg_host,
        pg_port=_env_int("POSTGRES_PORT", 5432),
        pg_user=_env("POSTGRES_USER", "serving"),
        pg_password=pg_pass,
        pg_db=_env("POSTGRES_DB", "serving"),
        redis_host=_env("REDIS_HOST"),
        redis_port=_env_int("REDIS_PORT", 6379),
        redis_db=_env_int("REDIS_DB", 2),
    )
