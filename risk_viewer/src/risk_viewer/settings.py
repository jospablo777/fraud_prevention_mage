"""Configuration, read from environment variables of the same name in upper case."""

from functools import cache

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    lake_root: str = "/var/lib/lake"

    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "fraud"
    postgres_user: str = "fraud"
    postgres_password: str = "local-only"

    scoring_url: str = "http://localhost:8090"
    scoring_token: str = "local-only"
    watch_port: int = 8502  # for the links to Model watch
    desk_port: int = 8503  # and to the Case desk

    refresh_seconds: int = 5


@cache
def settings() -> Settings:
    return Settings()
