"""Runs the API: `data-synthesizer` or `python -m data_synthesizer`."""

import logging
import os

import uvicorn


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    uvicorn.run(
        "data_synthesizer.api:create_app",
        factory=True,
        host=os.getenv("HOST", "127.0.0.1"),  # the image sets 0.0.0.0
        port=int(os.getenv("PORT", "8000")),
        access_log=False,
    )


if __name__ == "__main__":
    main()
