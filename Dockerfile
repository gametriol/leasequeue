FROM rust:1.100.1-trixie AS chef
RUN cargo install cargo-chef --locked
RUN cargo install cargo-nextest --locked
WORKDIR /app

FROM chef AS planner
COPY Cargo.toml Cargo.lock* ./
COPY src ./src
COPY tests ./tests
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --tests --recipe-path recipe.json

COPY . .
RUN cargo test --offline --locked --no-run \
    && cargo build --release --offline --locked --bin leasequeue-verify

FROM rust:1.100.1-trixie
RUN useradd --create-home --shell /bin/bash verifier
COPY --from=builder /usr/local/cargo /usr/local/cargo
WORKDIR /workspace
COPY --from=builder /app /workspace
RUN chown -R verifier:verifier /workspace

USER verifier

CMD ["cargo", "test", "--offline", "--locked"]
