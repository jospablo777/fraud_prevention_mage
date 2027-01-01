"""Configuration, read from environment variables of the same name in upper case."""

from pydantic import Field

from web_kit.serve import AppSettings


class Settings(AppSettings):
    port: int = 8502

    monitoring_url: str = Field(
        default="http://127.0.0.1:8091", description="The MageML service that writes the results"
    )
    monitoring_token: str = "local-only"
    simulator_url: str = Field(
        default="", description="Empty: a real bank, so the pages of the simulated one are absent"
    )
    dashboard_port: int = Field(default=8501, description="For the link to the dashboard")
    desk_port: int = Field(default=8503, description="For the link to the Case desk")
