"""Runs the app: `model-watch` or `python -m model_watch`."""

import logging

import uvicorn

from model_watch.settings import Settings


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx2").setLevel(logging.WARNING)
    settings = Settings()
    uvicorn.run(
        "model_watch.app:create_app",
        factory=True,
        host=settings.host,
        port=settings.port,
        access_log=False,
    )


if __name__ == "__main__":
    main()
