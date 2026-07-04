from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Shared configuration for the API and the consumer."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # PostgreSQL
    postgres_user: str = "events"
    postgres_password: str = "events"
    postgres_db: str = "events"
    postgres_host: str = "postgres"
    postgres_port: int = 5432

    # RabbitMQ
    rabbitmq_user: str = "events"
    rabbitmq_password: str = "events"
    rabbitmq_host: str = "rabbitmq"
    rabbitmq_port: int = 5672
    rabbitmq_mgmt_port: int = 15672

    # Topology
    rabbitmq_exchange: str = "events.direct"
    rabbitmq_routing_key: str = "event.created"
    rabbitmq_main_queue: str = "events.main"

    # Consumer / retry
    max_retries: int = 4
    consumer_prefetch: int = 50

    # Currency
    rate_api_url: str = "https://open.er-api.com/v6/latest/USD"
    rate_cache_ttl_seconds: int = 3600

    # Ports
    api_port: int = 8000
    metrics_port: int = 8001

    @property
    def database_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def rabbitmq_management_url(self) -> str:
        return f"http://{self.rabbitmq_host}:{self.rabbitmq_mgmt_port}"


settings = Settings()
