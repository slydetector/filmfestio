# syntax=docker/dockerfile:1
#
# filmfestio — AIOStreams film-festival catalog daemon.
# Multi-stage: build in rust:slim-bookworm, run in debian:bookworm-slim.
#
# No USER instruction: the container runs as root by default. Override with
# `docker run -u <uid>:<gid>` (the AIOStreams / AIOMetadata convention) and make
# the /data volume writable by that UID.

# ===== builder =====
FROM rust:slim-bookworm AS builder
WORKDIR /app
# .dockerignore excludes target/, tmp/, filmfestio-data/, .git/, docs/
COPY . .
RUN cargo build --release --bin filmfestio

# ===== runtime =====
# debian:bookworm-slim provides glibc + libgcc_s (the binary's runtime deps).
# ca-certificates is required: reqwest (native-TLS) verifies HTTPS to TMDB
# against the system root CAs, which the slim image does not ship.
# The UI assets (index/configure/logo) are embedded in the binary via
# include_str!/include_bytes!, so the runtime is just the binary + the data dir.
FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/filmfestio /usr/local/bin/filmfestio
RUN mkdir -p /data
VOLUME /data
ENV FILMFESTIO_DATA_DIR=/data
EXPOSE 7000
ENTRYPOINT ["/usr/local/bin/filmfestio"]
CMD ["serve"]
