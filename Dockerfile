# VayuMQ: `docker build -t vayumq .` then `docker run -p 9092:9092 vayumq`
# Releases use Dockerfile.release, which packages the prebuilt release binaries instead.
FROM rust:1-slim-trixie AS chef
# Optional: --build-arg CARGO_BUILD_JOBS=4 to cap compile parallelism.
ARG CARGO_BUILD_JOBS
RUN cargo install cargo-chef --locked
WORKDIR /src

FROM chef AS plan
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY src src
RUN cargo chef prepare --recipe-path recipe.json

# Dependencies get their own layer, so a source-only change reuses it from the build cache.
FROM chef AS build
ARG CARGO_BUILD_JOBS
COPY --from=plan /src/recipe.json recipe.json
RUN cargo chef cook --release --locked --recipe-path recipe.json
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY src src
RUN cargo build --release --locked && mkdir /data

# glibc + libgcc only, runs as uid 65532, no shell.
FROM gcr.io/distroless/cc-debian13:nonroot
LABEL org.opencontainers.image.vendor="VayuMQ" \
      org.opencontainers.image.url="https://vayumq.com" \
      org.opencontainers.image.documentation="https://docs.vayumq.com" \
      org.opencontainers.image.source="https://github.com/vayumq/vayumq" \
      org.opencontainers.image.description="VayuMQ: Kafka-compatible streaming in one Rust binary" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
COPY --from=build /src/target/release/vayu /usr/local/bin/vayu
COPY --from=build --chown=65532:65532 /data /data
ENV VAYUMQ_LISTEN=0.0.0.0:9092 VAYUMQ_DATA_DIR=/data VAYUMQ_ADVERTISED_HOST=localhost
VOLUME /data
EXPOSE 9092
ENTRYPOINT ["/usr/local/bin/vayu"]
CMD ["start"]
