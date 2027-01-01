# syntax=docker/dockerfile:1
ARG PYTHON=3.12.16

FROM python:${PYTHON}-slim-trixie AS build
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /bin/
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock ./
# NumPy's own test suite takes 9 MB.
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project \
    && find .venv -type d -name tests -prune -exec rm -r {} +
COPY README.md ./
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-dev --no-editable
# Downloaded now, so the running container needs no internet.
RUN HOME=/app .venv/bin/python -c "import duckdb; duckdb.sql('INSTALL delta')"

FROM python:${PYTHON}-slim-trixie
ENV PATH=/app/.venv/bin:$PATH HOME=/app PYTHONPATH=/app PYTHONUNBUFFERED=1 HOST=0.0.0.0
RUN useradd --uid 10001 --no-create-home fraud && install -d -o fraud /app /var/lib/lake
WORKDIR /app
COPY --from=build --chown=fraud /app/.duckdb ./.duckdb
COPY --from=build /app/.venv ./.venv
# `kit` is the folder web_kit and `pipeline` the MageML project. compose.yaml names both.
COPY --from=kit __init__.py serve.py ./web_kit/
COPY --from=kit kit ./web_kit/kit
COPY --from=pipeline __init__.py contracts.py explanations.py features.py risk.py rules.py \
    scorecard.py usual.py whatif.py ./fraud_prevention_pipeline/
COPY --from=pipeline models/checks.json models/scorecard.json models/versions.npz \
    ./fraud_prevention_pipeline/models/
USER fraud
# Reads the scorecard, so a file missing above fails the build.
RUN ["python", "-c", "import case_desk.app; from case_desk.questions import Questions; Questions()"]
EXPOSE 8503
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s \
    CMD ["python", "-c", "import urllib.request as r; r.urlopen('http://127.0.0.1:8503/health', timeout=2)"]
CMD ["case-desk"]
