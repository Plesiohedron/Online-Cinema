from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap: str = Field(validation_alias="KAFKA_BOOTSTRAP_SERVERS")
    schema_registry_url: str = Field(validation_alias="SCHEMA_REGISTRY_URL")
    topic: str = Field(default="movie-events", validation_alias="KAFKA_TOPIC")
    schema_path: str = Field(validation_alias="SCHEMA_PATH")
    partition_key: str = Field(
        default="user_id", validation_alias="PARTITION_KEY"
    )
    log_level: str = Field(default="INFO", validation_alias="PRODUCER_LOG_LEVEL")
    generator_enabled: bool = Field(
        default=True, validation_alias="GENERATOR_ENABLED"
    )
    generator_interval_sec: float = Field(
        default=1.0, validation_alias="GENERATOR_INTERVAL_SEC"
    )


def load_settings() -> Settings:
    return Settings()
