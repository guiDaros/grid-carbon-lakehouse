# Local Airflow for `make up` / `make demo` (specs/006, D-32 to D-34). Local use only: production
# runs the same CLI commands as Container Apps Jobs, without Airflow (ADR-0003).
#
# Two Python environments that share no package: Airflow's, as the official image ships it, and
# gridcarbon's own in /opt/gridcarbon, installed from uv.lock. Build context: the repository root
# (see .dockerignore, which keeps everything not listed there out of it, `.env` included).

# Official image, pinned by tag and digest (tags can be moved).
ARG AIRFLOW_IMAGE=apache/airflow:slim-3.4.1-python3.12@sha256:905da62be50f8121ff4ee61efd567bf196ac575dd86f5fce487fdb53ef06f4f8

FROM ${AIRFLOW_IMAGE} AS gridcarbon
USER root
RUN install -d -o airflow -g root /opt/gridcarbon /opt/build
USER airflow
WORKDIR /opt/build
# The image's own uv and Python: nothing else is downloaded than what uv.lock names.
ENV UV_PROJECT_ENVIRONMENT=/opt/gridcarbon \
    UV_PYTHON=3.12 \
    UV_PYTHON_PREFERENCE=only-system \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1
# Dependencies first, so that a change to the code does not install them again.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --no-cache
COPY src ./src
RUN uv sync --locked --no-dev --no-editable --no-cache

FROM ${AIRFLOW_IMAGE}
# Holds Airflow's environment to the release's constraints file. No package is added.
RUN pip install --no-cache-dir "apache-airflow==3.4.1" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt"
USER root
USER airflow
COPY --from=gridcarbon /opt/gridcarbon /opt/gridcarbon
# Every DuckDB extension a run needs, in the image so that it downloads nothing: `delta` and
# `azure` to read the lake (gridcarbon.storage.configure_duckdb), and `icu` for gold.publish, whose
# `connect(config={"TimeZone": ...})` autoloads it although the package links it statically. They
# are fetched for the DuckDB of uv.lock, installed above, into ~/.duckdb/extensions/v<version>/.
RUN /opt/gridcarbon/bin/python -c "import duckdb; c = duckdb.connect(); c.execute('INSTALL delta'); c.execute('INSTALL azure'); c.execute('INSTALL icu')"
COPY dbt /opt/gridcarbon-project/dbt
COPY docker/airflow/init_lake.py docker/airflow/lake_report.py /opt/gridcarbon-project/
COPY orchestration/airflow/dags /opt/airflow/dags
