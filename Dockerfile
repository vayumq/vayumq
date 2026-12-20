# VayuMQ: `docker build -t vayumq .` then `docker run -p 9092:9092 vayumq`
FROM rust:1-slim-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY src src
COPY ui ui
COPY assets assets
RUN cargo build --release --locked && mkdir /data

# glibc + libgcc only, runs as uid 65532, no shell.
FROM gcr.io/distroless/cc-debian13:nonroot
LABEL org.opencontainers.image.vendor="Cubiconix Technologies Private Limited" \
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
