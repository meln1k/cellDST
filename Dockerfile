# syntax=docker/dockerfile:1.7

ARG RUST_VERSION=1.98.1
ARG CELLD_COMMIT=unknown

# celld links a V8 with workerd's promise context patches, which Nix builds
# (nix/README.md). Pass it as a named build context holding librusty_v8.a and
# src_binding.rs:
#
#   nix build '.#rusty-v8^out,binding' --out-link /tmp/rusty-v8
#   mkdir -p /tmp/rusty-v8-context
#   cp -L /tmp/rusty-v8 /tmp/rusty-v8-context/librusty_v8.a
#   cp -L /tmp/rusty-v8-binding /tmp/rusty-v8-context/src_binding.rs
#   docker buildx build --build-context rusty-v8=/tmp/rusty-v8-context .
#
# Without it this stage is empty and the build fails at the v8 crate. The
# archive compiles against nixpkgs' glibc headers, so celld links and runs on
# glibc 2.39 or later: Debian trixie, not bookworm.
FROM scratch AS rusty-v8

FROM rust:${RUST_VERSION}-trixie AS build
ARG TARGETARCH
COPY --from=rusty-v8 / /rusty-v8/
ENV RUSTY_V8_ARCHIVE=/rusty-v8/librusty_v8.a \
    RUSTY_V8_SRC_BINDING_PATH=/rusty-v8/src_binding.rs
# `release` for shipped artifacts; a fast-loop caller passes `lab` to skip
# the fat-LTO relink and keep incremental state in the target cache.
ARG CELLD_PROFILE=release
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY .cargo ./.cargo
COPY crates ./crates
RUN --mount=type=cache,id=celld-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=celld-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=celld-target-${TARGETARCH},target=/src/target,sharing=locked \
    mkdir -p /out && \
    cargo build --profile "${CELLD_PROFILE}" --locked -p celld && \
    install -m 755 "target/${CELLD_PROFILE}/celld" /out/celld

# Debian bookworm's esbuild predates the es2024 target celld uses.
FROM node:22-bookworm-slim AS esbuild
RUN npm install --global esbuild@0.28.2

# The final image depends on this stage, so a break in the engine's tests or
# lints stops the build.
FROM build AS test
ARG TARGETARCH
RUN rustup component add clippy
# The facet integration test copies the example and bundles it with esbuild;
# the ltx fault-injection oracle diffs databases with the sqlite3 CLI.
COPY examples/facets ./examples/facets
COPY --from=esbuild /usr/local/lib/node_modules/esbuild/bin/esbuild /usr/local/bin/esbuild
RUN apt-get update && \
    apt-get install -y --no-install-recommends sqlite3 && \
    rm -rf /var/lib/apt/lists/*
RUN --mount=type=cache,id=celld-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=celld-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=celld-target-${TARGETARCH},target=/src/target,sharing=locked \
    cargo test --profile "${CELLD_PROFILE}" --locked && \
    cargo clippy --profile "${CELLD_PROFILE}" --all-targets --locked -- -D warnings

FROM debian:trixie-slim
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*
ARG CELLD_COMMIT
ARG CELLD_VERSION=unknown
LABEL org.opencontainers.image.title="celld" \
      org.opencontainers.image.revision="${CELLD_COMMIT}" \
      org.opencontainers.image.version="${CELLD_VERSION}"
COPY LICENSE NOTICE /usr/share/doc/celld/
COPY --from=test /out/celld /usr/local/bin/celld
ENTRYPOINT ["/usr/local/bin/celld"]
