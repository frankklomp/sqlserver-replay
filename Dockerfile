# Replay client image for running sql-replay inside the cluster, next to the target.
# It contains no capture data: the capture is copied into the pod at run time
# (see k8s/run-in-cluster.sh).
FROM python:3.12-slim-bookworm

# Microsoft ODBC Driver 18 for SQL Server (accepting its EULA is required to install it).
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl gnupg ca-certificates \
 && curl -fsSL https://packages.microsoft.com/keys/microsoft.asc \
    | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
 && echo "deb [arch=amd64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" \
    > /etc/apt/sources.list.d/mssql-release.list \
 && apt-get update \
 && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 unixodbc \
 && apt-get purge -y curl gnupg \
 && apt-get autoremove -y \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml LICENSE ./
COPY src ./src
RUN pip install --no-cache-dir '.[sqlserver]'

COPY k8s/entrypoint.sh /usr/local/bin/replay-entrypoint
RUN chmod 0755 /usr/local/bin/replay-entrypoint && useradd -u 10001 -m replay
USER 10001
ENTRYPOINT ["/usr/local/bin/replay-entrypoint"]
