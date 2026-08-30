from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    redis_url: str = "redis://localhost:6379/0"
    stream_name: str = "task_stream"
    consumer_group: str = "task_workers_group"
    dlq_stream_name: str = "task_dlq_stream"
    task_ttl_seconds: int = 86400  # 24 hours
    block_timeout_ms: int = 2000
    min_idle_time_ms: int = 10000  # Reclaim tasks idle > 10s

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")


settings = Settings()
