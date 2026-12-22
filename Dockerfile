# The example todo server, and with --target e2e-tests, the end-to-end tests that run against one
FROM rust:1-slim-trixie AS builder
WORKDIR /sdk
COPY Cargo.toml Cargo.lock README.md ./
COPY src src
COPY examples examples
RUN cargo build --release --locked --example todo-server && cp target/release/examples/todo-server /todo-server

FROM builder AS e2e-builder
COPY tests tests
RUN cargo test --locked --no-run --test todo_server --message-format=json > build.json \
    && cp "$(sed -n 's/.*"executable":"\([^"]*todo_server[^"]*\)".*/\1/p' build.json)" /todo-server-tests

FROM gcr.io/distroless/cc-debian13:nonroot AS e2e-tests
COPY --from=e2e-builder /todo-server-tests /todo-server-tests
ENTRYPOINT ["/todo-server-tests"]
CMD ["--ignored", "--test-threads=1", "--nocapture"]

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=builder /todo-server /todo-server
EXPOSE 8099
ENTRYPOINT ["/todo-server"]
