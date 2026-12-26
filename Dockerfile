# The board server image: the web view built with Bun, embedded into the `board` binary.
FROM oven/bun:1.5.0-slim AS web
WORKDIR /src/web
COPY web/package.json web/bun.lock ./
RUN bun install --frozen-lockfile
COPY web/ ./
RUN bun run build

FROM rust:1.100.1-slim-trixie AS build
ARG TARGETARCH
RUN apt-get update \
    && apt-get install -y --no-install-recommends musl-tools \
    && rm -rf /var/lib/apt/lists/* \
    && case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
        amd64) target=x86_64-unknown-linux-musl ;; \
        arm64) target=aarch64-unknown-linux-musl ;; \
        *) echo "unsupported arch: ${TARGETARCH:-$(dpkg --print-architecture)}" >&2; exit 1 ;; \
       esac \
    && rustup target add "$target" \
    && printf '%s\n' "$target" > /etc/rust-musl-target
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY prompts/ prompts/
COPY --from=web /src/web/dist web/dist
# The commit the image is built from (no .git in the build context), which /healthz reports,
# and its committer time in seconds, the order stamp every answer reports. Declared last, so
# a new commit reuses every layer above.
ARG BOARD_COMMIT=unknown
ARG BOARD_BUILT=unknown
RUN target=$(cat /etc/rust-musl-target) \
    && BOARD_COMMIT=${BOARD_COMMIT} BOARD_BUILT=${BOARD_BUILT} \
       cargo build --release --locked -p board --target "$target" \
    && cp "target/${target}/release/board" /src/board \
    && if readelf -l /src/board | grep -q INTERP; then \
         echo "error: /src/board is not statically linked" >&2; exit 1; \
       fi

# Minimal Debian 13 runtime (CA certificates, tzdata, /tmp; no shell, glibc, or package manager).
# Both `release` and default targets copy a statically linked musl `board` binary.
FROM gcr.io/distroless/static-debian13:nonroot AS runtime
USER 10001:10001
ENTRYPOINT ["board"]
CMD ["serve", "--config", "/etc/agent-board/server.toml"]

# The published image (`--target release`): the static binaries from the release workflow,
# unpacked to dist/linux-<arch>/board, so the image runs the same binary as the archives.
FROM runtime AS release
ARG TARGETARCH
COPY dist/linux-${TARGETARCH}/board /usr/local/bin/board

# The default target: built from source, as `deploy/compose.yaml` does.
FROM runtime
COPY --from=build /src/board /usr/local/bin/board
