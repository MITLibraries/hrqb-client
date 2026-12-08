FROM python:3.13-slim

# set path for Oracle client libraries
ENV LD_LIBRARY_PATH=/opt/lib/

RUN apt-get update && \
    apt-get upgrade -y && \
    apt-get install -y --no-install-recommends git ca-certificates unzip libaio1t64 && \
    rm -rf /var/lib/apt/lists/*

# install Oracle 19.x client libraries; the vendored client and libaio symlink are
# x86_64-only, so this image must be built and deployed as linux/amd64
RUN ln -s /usr/lib/x86_64-linux-gnu/libaio.so.1t64 /usr/lib/libaio.so.1
ENV INSTANTCLIENT_FILENAME=instantclient-basiclite-linux.x64-19.23.0.0.0dbru.zip
COPY vendor/$INSTANTCLIENT_FILENAME /
RUN unzip -j $INSTANTCLIENT_FILENAME -d /opt/lib/ && rm /$INSTANTCLIENT_FILENAME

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
