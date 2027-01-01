# Dagster 1.13 image for the streaming platform's orchestration services.
# The webserver serves the Dagster UI on :3000 and the daemon runs the
# daily pipeline schedule; both use this image (see docker-compose.yml).
# The code location is app.dagster_defs (see dagster/workspace.yaml).
FROM python:3.12-slim

WORKDIR /opt/dagster-code

# The Dagster code imports the backend's app package (settings, models,
# the Iceberg export), so install the backend requirements plus Dagster.
COPY backend/requirements.txt /tmp/backend-requirements.txt
COPY dagster/requirements.txt /tmp/dagster-requirements.txt
RUN pip install --no-cache-dir -r /tmp/backend-requirements.txt \
        -r /tmp/dagster-requirements.txt && \
    rm /tmp/backend-requirements.txt /tmp/dagster-requirements.txt

# The code location: the backend's app package, so the Dagster assets
# read the same settings the backend uses, plus the workspace and
# instance config for this image.
COPY backend/app /opt/dagster-code/app
COPY dagster/dagster.yaml dagster/workspace.yaml /opt/dagster-code/

ENV DAGSTER_HOME=/opt/dagster-home \
    PYTHONPATH=/opt/dagster-code

RUN mkdir -p /opt/dagster-home
