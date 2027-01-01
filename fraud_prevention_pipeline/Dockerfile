# syntax=docker/dockerfile:1
# Three services from one project: `scoring` (the default), `monitoring` and `analysis`.
ARG PYTHON=3.12.16

# MageML itself: tests the scoring on its samples and exports the services. The packages of the
# monitoring and the analysis are absent here: an export writes the same files without them and
# lists them as missing in its report. One of them, ruptures, needs a C compiler on Python 3.14.
FROM python:${PYTHON}-slim-trixie AS export
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /bin/
ENV UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never UV_PROJECT_ENVIRONMENT=/opt/mageml \
    PATH=/opt/mageml/bin:$PATH MAGE_DATA_DIR=/tmp/mage
WORKDIR /src/fraud_prevention_pipeline
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-default-groups --group mageml --group scoring --no-install-project
COPY . .
RUN mage service test fraud-scoring --project "$PWD" \
    && mage service export fraud-scoring --project "$PWD" --out /export/scoring \
    && mage service export model-monitoring --project "$PWD" --out /export/monitoring \
    && mage service export case-analysis --project "$PWD" --out /export/analysis

# What all services have: the engine, a user and the settings of the engine.
FROM python:${PYTHON}-slim-trixie AS service
RUN useradd --uid 10001 --no-create-home fraud \
    && install -d -o fraud /var/lib/mage-service /var/lib/lake
WORKDIR /srv/mage-service
# The mageml-engine wheel ships the engine already compiled for amd64 and arm64.
COPY --from=export /opt/mageml/bin/mage-service /usr/local/bin/
COPY pyproject.toml uv.lock /srv/packages/
ENV MAGE_SERVICE_DIR=/srv/mage-service \
    MAGE_SERVICE_DATA=/var/lib/mage-service \
    MAGE_SERVICE_HOST=0.0.0.0 \
    MAGE_SERVICE_PORT=8080 \
    PYTHONPATH=/srv/mage-service/python \
    PYTHONUNBUFFERED=1
# The engine has over 100 threads. With six processors, its two allocators (jemalloc and the
# C library's) spread them over up to 72 pools with partly used blocks. With two pools each, the
# replay of six weeks needs 680 MB in place of 1,190, at the same speed (benchmarks/README.md).
ENV _RJEM_MALLOC_CONF=narenas:2,tcache_max:4096 \
    MALLOC_ARENA_MAX=2
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s CMD ["mage-service", "health"]
ENTRYPOINT ["mage-service"]
CMD ["serve"]

FROM service AS monitoring
# NannyML imports LightGBM, which needs OpenMP.
RUN apt-get update && apt-get install --yes --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*
# uv is mounted for this step only. The packages bring 190 MB of tests and example data.
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=from=ghcr.io/astral-sh/uv:0.14.0,source=/uv,target=/bin/uv \
    cd /srv/packages \
    && UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/usr/local uv sync \
        --locked --no-default-groups --group monitoring --compile-bytecode --inexact \
    && find /usr/local/lib/python3.*/site-packages -type d -name tests \
        -not -path '*/evidently/*' -prune -exec rm -r {} + \
    && rm -r /usr/local/lib/python3.*/site-packages/nannyml/datasets/data
# DuckDB reads the lake with an extension. It is downloaded now, so the running container
# needs no internet. Matplotlib keeps its list of fonts there as well.
ENV HOME=/srv/home MPLCONFIGDIR=/srv/home/matplotlib
RUN mkdir /srv/home && python -c "import duckdb; duckdb.sql('INSTALL delta')" \
    && chown -R fraud /srv/home
COPY --from=export /export/monitoring/python ./python
COPY --from=export /export/monitoring/fraud_prevention_pipeline ./fraud_prevention_pipeline
COPY --from=export /export/monitoring/service.json ./
USER fraud
# `validate` checks the files. The second command imports each block, so a package missing
# above fails the build.
RUN mage-service validate \
    && python -c "import glob, runpy; [runpy.run_path(path) for path in glob.glob('fraud_prevention_pipeline/*/*.py')]"

FROM service AS analysis
# CatBoost asks for two libraries that draw charts, and runs without them. They and what only
# they need take 300 MB.
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=from=ghcr.io/astral-sh/uv:0.14.0,source=/uv,target=/bin/uv \
    cd /srv/packages \
    && UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/usr/local uv sync \
        --locked --no-default-groups --group analysis --compile-bytecode --inexact \
        $(printf -- '--no-install-package %s ' contourpy cycler fonttools graphviz kiwisolver \
            matplotlib pillow plotly pyparsing tenacity) \
    && find /usr/local/lib/python3.*/site-packages -type d -name tests -prune \
        -exec rm -r {} +
ENV HOME=/srv/home
RUN mkdir /srv/home && python -c "import duckdb; duckdb.sql('INSTALL delta')" \
    && chown -R fraud /srv/home
COPY --from=export /export/analysis/python ./python
COPY --from=export /export/analysis/fraud_prevention_pipeline ./fraud_prevention_pipeline
COPY --from=export /export/analysis/service.json ./
USER fraud
# As above. This one reads both models as well.
RUN mage-service validate \
    && python -c "import glob, runpy; [runpy.run_path(path) for path in glob.glob('fraud_prevention_pipeline/*/*.py')]"

FROM service AS scoring
# NumPy's own test suite takes 9 MB.
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=from=ghcr.io/astral-sh/uv:0.14.0,source=/uv,target=/bin/uv \
    cd /srv/packages \
    && UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/usr/local uv sync \
        --locked --no-default-groups --group scoring --compile-bytecode --inexact \
    && find /usr/local/lib/python3.*/site-packages -type d -name tests -prune \
        -exec rm -r {} +
COPY --from=export /export/scoring/python ./python
COPY --from=export /export/scoring/fraud_prevention_pipeline ./fraud_prevention_pipeline
COPY --from=export /export/scoring/service.json ./
USER fraud
# As above. This one reads the scorecard as well.
RUN mage-service validate \
    && python -c "import glob, runpy; [runpy.run_path(path) for path in glob.glob('fraud_prevention_pipeline/*/*.py')]"
