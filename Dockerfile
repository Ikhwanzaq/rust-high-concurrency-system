FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src/bin && echo 'fn main() {}' > src/main.rs && echo 'fn main() {}' > src/bin/kvbench.rs && touch src/lib.rs \
    && cargo build --release --locked && rm -rf src
COPY src ./src
RUN touch src/main.rs src/lib.rs src/bin/kvbench.rs && cargo build --release --locked && mkdir /data

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /src/target/release/kvd /src/target/release/kvbench /usr/local/bin/
# Empty and owned by the runtime user, so a volume mounted here is writable: `--dir /data`.
COPY --from=build --chown=65532:65532 /data /data
USER 65532:65532
EXPOSE 6379 9121
ENTRYPOINT ["kvd", "--bind", "0.0.0.0:6379", "--metrics", "0.0.0.0:9121"]
