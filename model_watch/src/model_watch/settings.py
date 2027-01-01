"""Configuration, read from environment variables of the same name in upper case."""

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

REPOSITORY = Path(__file__).resolve().parents[3]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_ignore_empty=True)

    host: str = "0.0.0.0"
    port: int = 8502

    postgres_host: str = "127.0.0.1"
    postgres_port: int = 5432
    postgres_db: str = "fraud"
    postgres_user: str = "fraud"
    postgres_password: str = "local-only"

    monitoring_url: str = Field(
        default="http://127.0.0.1:8091", description="The MageML service that writes the results"
    )
    monitoring_token: str = "local-only"
    simulator_url: str = Field(
        default="", description="Empty: a real bank, so the pages of the simulated one are absent"
    )
    dashboard_port: int = Field(default=8501, description="For the link to the other dashboard")

    kit_folder: Path = Field(
        default=REPOSITORY / "web_kit" / "kit", description="Scripts and styles of both web apps"
    )
