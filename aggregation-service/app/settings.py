from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    clickhouse_url: str = Field(validation_alias="CLICKHOUSE_URL")
    clickhouse_user: str = Field(default="default", validation_alias="CLICKHOUSE_USER")
    clickhouse_password: str = Field(
        default="", validation_alias="CLICKHOUSE_PASSWORD"
    )
    postgres_dsn: str = Field(validation_alias="POSTGRES_DSN")
    cron_interval_sec: int = Field(default=30, validation_alias="CRON_INTERVAL_SEC")

    minio_endpoint: str = Field(validation_alias="MINIO_ENDPOINT")
    minio_access_key: str = Field(validation_alias="MINIO_ACCESS_KEY")
    minio_secret_key: str = Field(validation_alias="MINIO_SECRET_KEY")
    minio_bucket: str = Field(validation_alias="MINIO_BUCKET")
    s3_daily_prefix: str = Field(default="daily", validation_alias="S3_DAILY_PREFIX")
    s3_format: str = Field(default="json", validation_alias="S3_FORMAT")
    s3_use_ssl: bool = Field(default=False, validation_alias="S3_USE_SSL")
    s3_max_retries: int = Field(default=4, validation_alias="S3_MAX_RETRIES")
    s3_backoff_base_sec: float = Field(
        default=0.5, validation_alias="S3_BACKOFF_BASE_SEC"
    )

    export_cron: bool = Field(default=True, validation_alias="EXPORT_AFTER_AGG")


def load_settings() -> Settings:
    return Settings()
