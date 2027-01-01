"""Configuration, read from environment variables of the same name in upper case."""

from pathlib import Path

from pydantic import Field

from web_kit.serve import AppSettings


class Settings(AppSettings):
    port: int = 8503

    lake_root: Path = Path("/var/lib/lake")
    dashboard_port: int = Field(default=8501, description="For the link to the dashboard")
    watch_port: int = Field(default=8502, description="For the links to Model watch")
