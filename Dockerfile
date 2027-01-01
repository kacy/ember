FROM debian:trixie-slim AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    clang-19 \
    curl \
    llvm-19 \
    && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL https://pithlang.org/install.sh | sh
ENV PATH="/root/.pith/bin:/usr/lib/llvm-19/bin:${PATH}"

WORKDIR /usr/src/ember
COPY pith.toml ./
COPY src ./src

RUN mkdir -p bin && \
    PITH_CPU=baseline pith build --release src/main.pith -o bin/ember-server && \
    PITH_CPU=baseline pith build --release src/cli_main.pith -o bin/ember-cli

# ---

FROM debian:trixie-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd -g 65532 ember && \
    useradd -u 65532 -g ember -s /sbin/nologin -M ember

COPY --from=builder /usr/src/ember/bin/ember-server /usr/local/bin/ember-server
COPY --from=builder /usr/src/ember/bin/ember-cli /usr/local/bin/ember-cli

RUN mkdir -p /data && chown ember:ember /data
VOLUME /data

USER ember

# Clients reach the container over Docker's bridge network (non-loopback),
# matching docker-compose.yml and helm/ember/values.yaml. Set EMBER_REQUIREPASS
# (or EMBER_REQUIREPASS_FILE / EMBER_ACLFILE) before exposing in production.
ENV EMBER_HOST=0.0.0.0 \
    EMBER_DATA_DIR=/data \
    EMBER_PROTECTED_MODE=no

EXPOSE 6379
EXPOSE 6380
EXPOSE 9100

LABEL org.opencontainers.image.title="ember" \
      org.opencontainers.image.description="low-latency distributed cache" \
      org.opencontainers.image.source="https://github.com/kacy/ember"

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD ["ember-server", "--healthcheck"]

ENTRYPOINT ["ember-server"]
