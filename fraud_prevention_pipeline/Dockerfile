# syntax=docker/dockerfile:1
ARG PYTHON=3.14.11

# The full MageML environment: tests the service on its samples and exports it.
FROM python:${PYTHON}-slim-trixie AS export
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /bin/
ENV UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never UV_PROJECT_ENVIRONMENT=/opt/mageml \
    PATH=/opt/mageml/bin:$PATH MAGE_DATA_DIR=/tmp/mage
WORKDIR /src/fraud_prevention_pipeline
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-dev --no-install-project
COPY . .
RUN mage service test fraud-scoring --project "$PWD" \
    && mage service export fraud-scoring --project "$PWD" --out /export

# The exported service: the engine, its Python workers, six pipelines and the scorecard.
FROM python:${PYTHON}-slim-trixie
COPY pyproject.toml uv.lock /tmp/service/
# uv is mounted for this step only. NumPy's own test suite takes 9 MB.
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=from=ghcr.io/astral-sh/uv:0.14.0,source=/uv,target=/bin/uv \
    cd /tmp/service \
    && UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/usr/local uv sync \
        --locked --no-default-groups --compile-bytecode --inexact \
    && find /usr/local/lib/python3.*/site-packages -type d -name tests -prune \
        -exec rm -r {} + \
    && rm -r /tmp/service
RUN useradd --uid 10001 --no-create-home fraud \
    && install -d -o fraud /var/lib/mage-service /var/lib/lake
WORKDIR /srv/mage-service
# The mageml-engine wheel ships the engine already compiled for amd64 and arm64.
COPY --from=export /opt/mageml/bin/mage-service /usr/local/bin/
COPY --from=export /export/python ./python
COPY --from=export /export/fraud_prevention_pipeline ./fraud_prevention_pipeline
COPY --from=export /export/service.json ./
ENV MAGE_SERVICE_DIR=/srv/mage-service \
    MAGE_SERVICE_DATA=/var/lib/mage-service \
    MAGE_SERVICE_HOST=0.0.0.0 \
    MAGE_SERVICE_PORT=8080 \
    PYTHONPATH=/srv/mage-service/python \
    PYTHONUNBUFFERED=1
# The engine has over 100 threads. With six processors, its two allocators (jemalloc and the
# C library's) spread them over up to 72 pools with partly used blocks. With two pools each
# the service needs 670 MB in place of 1,050 and scores as fast.
ENV _RJEM_MALLOC_CONF=narenas:2,tcache_max:4096 \
    MALLOC_ARENA_MAX=2
USER fraud
# `validate` checks the files. The second command imports each block and reads the scorecard,
# so a package missing above fails the build.
RUN mage-service validate \
    && python -c "import glob, runpy; [runpy.run_path(path) for path in glob.glob('fraud_prevention_pipeline/*/*.py')]"
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s CMD ["mage-service", "health"]
ENTRYPOINT ["mage-service"]
CMD ["serve"]
