"""Runs the app: `case-desk` or `python -m case_desk`."""

import logging

import uvicorn

from case_desk.settings import Settings


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = Settings()
    uvicorn.run(
        "case_desk.app:create_app",
        factory=True,
        host=settings.host,
        port=settings.port,
        access_log=False,
    )


if __name__ == "__main__":
    main()
