# The dbt image: `dbt <command>` against Athena, e.g. `dbt build --select payments`. Built from
# the repo root; the project (dbt/) is baked in, so one commit is one version of the models.
# Python 3.12: dbt-athena's pinned mmh3 has no wheels for newer Pythons.
# checkov:skip=CKV_DOCKER_2:A batch task, not a service: Airflow tracks it by its exit code
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

COPY --from=ghcr.io/astral-sh/uv:0.13.8@sha256:5cc1805e2426484abca4ad46ea783bab281fdb225fd82d8ce6d66a81254bac85 /uv /bin/uv

WORKDIR /app
COPY dbt/pyproject.toml dbt/uv.lock dbt/.python-version ./
RUN uv sync --frozen --no-dev --no-install-project
COPY dbt/dbt_project.yml dbt/profiles.yml ./
COPY dbt/macros ./macros
COPY dbt/models ./models
COPY dbt/data-tests ./data-tests

RUN useradd --uid 10001 --create-home dbt && chown -R 10001 /app
USER 10001

# dbt writes target/ and logs/ next to the project; profiles.yml is here too.
ENV PATH="/app/.venv/bin:$PATH" DBT_PROFILES_DIR=/app PYTHONUNBUFFERED=1
ENTRYPOINT ["dbt"]
