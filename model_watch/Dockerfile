# syntax=docker/dockerfile:1
ARG PYTHON=3.12.16

FROM python:${PYTHON}-slim-trixie AS build
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /bin/
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock ./
# `--locked` would ask for the folder of the simulator, which only the tests need.
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev --no-install-project
COPY README.md ./
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev --no-editable

FROM python:${PYTHON}-slim-trixie
ENV PATH=/app/.venv/bin:$PATH PYTHONPATH=/app PYTHONUNBUFFERED=1 HOST=0.0.0.0
RUN useradd --uid 10001 --no-create-home fraud
WORKDIR /app
COPY --from=build /app/.venv ./.venv
# `kit` is the folder web_kit, a build context of its own. compose.yaml names it.
COPY --from=kit __init__.py serve.py ./web_kit/
COPY --from=kit kit ./web_kit/kit
USER fraud
EXPOSE 8502
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s \
    CMD ["python", "-c", "import urllib.request as r; r.urlopen('http://127.0.0.1:8502/health', timeout=2)"]
CMD ["model-watch"]
