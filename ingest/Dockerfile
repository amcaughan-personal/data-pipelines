# The ingest image: `python -m ingest --pipeline <name> --feed <feed> --start ... --end ...`.
# Built from the repo root, so the pipeline files are baked in next to the code: one commit
# is one version of both.
# checkov:skip=CKV_DOCKER_2:A batch task, not a service: Airflow tracks it by its exit code
FROM python:3.14-slim@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604

COPY --from=ghcr.io/astral-sh/uv:0.13.8@sha256:5cc1805e2426484abca4ad46ea783bab281fdb225fd82d8ce6d66a81254bac85 /uv /bin/uv

WORKDIR /app
COPY ingest/pyproject.toml ingest/uv.lock ingest/.python-version ./
RUN uv sync --frozen --no-dev --no-install-project
COPY ingest/src ./src
RUN uv sync --frozen --no-dev
COPY pipelines ./pipelines

RUN useradd --uid 10001 --no-create-home ingest
USER 10001

ENV PATH="/app/.venv/bin:$PATH" PIPELINES_DIR=/app/pipelines PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "ingest"]
