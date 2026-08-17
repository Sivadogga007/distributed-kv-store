# Multi-stage Dockerfile for high-performance Distributed Key-Value Store

# Stage 1: Build environment
FROM debian:bookworm-slim AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    cmake \
    ninja-build \
    liburing-dev \
    git \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY . /app

RUN cmake -B build -G Ninja \
    -DCMAKE_BUILD_TYPE=Release \
    -DBUILD_TESTS=OFF \
    -DBUILD_BENCHMARKS=OFF \
    && cmake --build build --parallel $(nproc)

# Stage 2: Minimal Distroless/Slim Runtime
FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    liburing2 \
    curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/kvstore
COPY --from=builder /app/build/kv_core /usr/local/bin/kvstore
COPY --from=builder /app/gateway /opt/kvstore/gateway

EXPOSE 8080 9090 7000

HEALTHCHECK --interval=5s --timeout=3s --retries=3 \
  CMD curl -f http://localhost:8080/health || exit 1

ENTRYPOINT ["/usr/local/bin/kvstore"]
