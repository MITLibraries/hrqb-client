FROM python:3.13-slim

RUN test "$(dpkg --print-architecture)" = "amd64" || \
    (echo "ERROR: Oracle Instant Client requires linux/amd64" >&2 && exit 1)

RUN apt-get update && \
    apt-get install -y --no-install-recommends git ca-certificates unzip libaio1t64 && \
    rm -rf /var/lib/apt/lists/*

# install Oracle 19.x Instant Client, required for the Data Warehouse "thick" connection
ARG INSTANTCLIENT_FILENAME=instantclient-basiclite-linux.x64-19.23.0.0.0dbru.zip
COPY vendor/${INSTANTCLIENT_FILENAME} /tmp/
RUN unzip -j /tmp/${INSTANTCLIENT_FILENAME} -d /opt/lib/ && \
    rm /tmp/${INSTANTCLIENT_FILENAME} && \
    ln -s /usr/lib/x86_64-linux-gnu/libaio.so.1t64 /usr/lib/libaio.so.1
ENV LD_LIBRARY_PATH=/opt/lib/

COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/uv
ENV UV_SYSTEM_PYTHON=1

WORKDIR /app

COPY pyproject.toml uv.lock ./
COPY hrqb ./hrqb

RUN uv export --locked --no-dev --no-emit-project \
        --format requirements.txt --output-file /tmp/requirements.txt && \
    uv pip install --system --no-deps -r /tmp/requirements.txt && \
    uv pip install --system --no-deps .

ENTRYPOINT ["hrqb"]
CMD []
