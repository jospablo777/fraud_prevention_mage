# syntax=docker/dockerfile:1
ARG PYTHON=3.12.16

FROM python:${PYTHON}-slim-trixie AS build
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /bin/
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock ./
# The packages' own test suites take 60 MB.
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --group bench --no-install-project \
    && find .venv -type d -name tests -prune -exec rm -r {} +
COPY README.md ./
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --group bench --no-editable
# Downloaded now, so the running container needs no internet.
RUN HOME=/app .venv/bin/python -c "import duckdb; duckdb.sql('INSTALL delta')"

FROM python:${PYTHON}-slim-trixie
ENV PATH=/app/.venv/bin:$PATH HOME=/app PYTHONPATH=/app/pipeline PYTHONUNBUFFERED=1 \
    STREAMLIT_SERVER_ADDRESS=0.0.0.0
RUN useradd --uid 10001 --no-create-home fraud && install -d -o fraud /app /var/lib/lake
WORKDIR /app
COPY --from=build --chown=fraud /app /app
COPY --chown=fraud .streamlit ./.streamlit
# `pipeline` is the MageML project, a build context of its own. compose.yaml names it.
COPY --from=pipeline --chown=fraud __init__.py contracts.py explanations.py features.py risk.py \
    scorecard.py \
    ./pipeline/fraud_prevention_pipeline/
COPY --from=pipeline --chown=fraud models/scorecard.json \
    ./pipeline/fraud_prevention_pipeline/models/
USER fraud
EXPOSE 8501
HEALTHCHECK --interval=10s --timeout=3s --start-period=15s \
    CMD ["python", "-c", "import urllib.request as r; r.urlopen('http://127.0.0.1:8501/_stcore/health', timeout=2)"]
CMD ["risk-viewer"]
