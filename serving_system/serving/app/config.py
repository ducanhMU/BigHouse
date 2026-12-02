from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings wired to BigHouse shared infrastructure (.env)."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    service_name: str = "serving-gateway"
    service_version: str = "2.0.0"

    # LLM (Google Gemini)
    gemini_api_key: str = ""
    gemini_chat_model: str = "gemini-3.5-flash-lite"
    gemini_embed_model: str = "gemini-embedding-001"
    embedding_dim: int = 768

    log_level: str = "INFO"

    # Shared PostgreSQL + pgvector (`postgres:5432/serving`)
    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_user: str = "serving"
    postgres_password: str = ""
    postgres_db: str = "serving"

    # Shared Redis (`redis:6379`, DB 2 so DB 0 Airflow & DB 1 Superset remain isolated)
    redis_host: str = "redis"
    redis_port: int = 6379
    redis_db: int = 2

    # Hybrid PixelRAG Asset Storage (Silo S3 when provisioned, else local /data/pixelrag volume)
    s3_endpoint: str = "http://object-storage:9000"
    serving_s3_access_key: str = ""
    serving_s3_secret_key: str = ""
    serving_s3_raw_bucket: str = "serving-raw"
    serving_s3_patch_bucket: str = "serving-patches"
    local_asset_dir: str = "/data/pixelrag"

    # Lakekeeper + Trino (role-scoped accounts from BigHouse)
    lakekeeper_catalog_uri: str = "http://lakekeeper:8181/catalog"
    lakekeeper_warehouse: str = "lakehouse"
    trino_host: str = "trino"
    trino_port: int = 8443
    trino_serving_user: str = "serving_user"
    trino_serving_user_password: str = ""
    trino_serving_ops_user: str = "serving_ops"
    trino_serving_ops_password: str = ""

    # OpenMetadata (Catalog Agent - Data Consumer bot)
    openmetadata_server_url: str = "http://openmetadata:8585"
    openmetadata_serving_bot_token: str = ""

    # Ops Agent backends (Prometheus, Elasticsearch, Airflow)
    prometheus_url: str = "http://prometheus:9090"
    elasticsearch_url: str = "http://elasticsearch:9200"
    es_serving_ops_user: str = "serving_ops"
    es_serving_ops_password: str = ""
    airflow_url: str = "http://airflow-apiserver:8080"
    airflow_serving_ops_user: str = "serving_ops"
    airflow_serving_ops_password: str = ""

    # Data Agent backend (Superset Gamma user)
    superset_url: str = "http://superset:8088"
    superset_serving_user: str = "serving_user"
    superset_serving_user_password: str = ""

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


settings = Settings()

