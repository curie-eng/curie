# Workload fixture image for tools/identity-e2e/connector_workload.py: the
# connector host package (as in apps/worker/Connector.Dockerfile) plus the
# receiver library and the fixture. The scenario runs it both as the hosted
# connector's server container and as the static connector host. Build from
# the repository root:
#   docker build -f tools/identity-e2e/connector_workload_fixture.Dockerfile \
#     -t curie-connector-workload-fixture:e2e .
FROM python:3.13.18-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7 AS builder
RUN pip install --no-cache-dir uv==0.10.7
WORKDIR /app
ENV UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
COPY . .
RUN uv sync --frozen --no-dev --no-editable --package curie-worker \
    && uv export --frozen --no-dev --no-editable --no-hashes \
        --package curie-connector-auth -o /tmp/connector-auth.txt \
    && uv pip install --python /app/.venv/bin/python -r /tmp/connector-auth.txt

FROM python:3.13.18-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 65532 connector \
    && useradd --uid 65532 --gid 65532 --no-create-home connector
WORKDIR /opt/connector
COPY --from=builder /app/.venv /app/.venv
COPY tools/identity-e2e/connector_workload_fixture.py /app/connector_workload_fixture.py
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
USER 65532:65532
CMD ["python3", "/app/connector_workload_fixture.py"]
