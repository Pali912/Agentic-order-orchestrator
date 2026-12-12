
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


PROJECT_ROOT = Path(__file__).resolve().parents[4]


class Settings(BaseSettings):
    service_name: str = "order-api"
    environment: str = "development"

    database_url: str
    sql_echo: bool = False

    kafka_bootstrap: str = "localhost:9092"
    elasticsearch_url: str = "http://localhost:9200"
    elasticsearch_index: str = "orders"

    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


settings = Settings()
