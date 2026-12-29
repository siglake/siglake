# One image for the three roles a table needs: `siglake ingest`, `siglake
# compact` and `siglake query`. Which one a container runs is its first
# argument, see deploy/k8s. The reader is a program of its own,
# `siglake-query`, that `siglake query` becomes: the image holds the two in
# one directory, which is where the one looks for the other.
#
# Built from the root of the checkout:
#
#   docker build -f deploy/Dockerfile -t siglake:dev .
#
# A release's image is built by scripts/release.sh, which also gives the
# commit it is built from (--build-arg SIGLAKE_COMMIT=...): the programs say
# it with --version and at /metrics.
#
# The compiler is the one rust-toolchain.toml names, whatever the base image
# brings: a build with another base image fetches it.
#
# The base images are arguments so that a build inside AWS can take them from
# a mirror, for example
#   --build-arg RUST_IMAGE=public.ecr.aws/docker/library/rust:1-bookworm
#   --build-arg RUNTIME_IMAGE=public.ecr.aws/docker/library/debian:bookworm-slim
ARG RUST_IMAGE=rust:1-bookworm
ARG RUNTIME_IMAGE=debian:bookworm-slim

FROM ${RUST_IMAGE} AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake clang protobuf-compiler python3 \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
ARG SIGLAKE_COMMIT=""
ENV SIGLAKE_COMMIT=${SIGLAKE_COMMIT}
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
# How the allocator is built is said there, for both builds below.
COPY .cargo .cargo
COPY src src
COPY query query
# The commands that ask a reader (`siglake sql` and the others) are a crate
# of their own, which siglake has by its path.
COPY client client
# The reader is a workspace of its own, so that the ingest binary does not
# carry a query engine: two builds, each with its own lock file. The binaries
# keep their symbol tables, for the names in a backtrace, and lose the line
# tables, which are most of their size.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    --mount=type=cache,target=/src/query/target \
    cargo build --release --locked \
 && cargo build --release --locked --manifest-path query/Cargo.toml \
 && mkdir /out \
 && cp target/release/siglake query/target/release/siglake-query /out/ \
 && strip --strip-debug /out/siglake /out/siglake-query
# The notices of the crates that are in the two programs, out of the sources
# they were built from above.
COPY LICENSE NOTICE ./
COPY scripts/notices.py scripts/notices.py
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    python3 scripts/notices.py /out/THIRD-PARTY-NOTICES.txt Cargo.toml query/Cargo.toml

FROM ${RUNTIME_IMAGE}
ARG SIGLAKE_COMMIT=""
LABEL org.opencontainers.image.title="siglake" \
      org.opencontainers.image.description="OTLP logs, traces and metrics in; Parquet and Iceberg tables out; SQL over them" \
      org.opencontainers.image.revision="${SIGLAKE_COMMIT}"
# The store is reached over TLS. The programs run as a user of their own; a
# volume they write to is given to its group by the pod (fsGroup).
#
# They run under a small init (tini). A container's first process is not
# stopped by a signal it has not yet said it handles, so a program started
# as that process and told to stop in its first moments never hears of it:
# on a cluster a compactor evicted in the second it started ran on for its
# whole grace period. Under the init such a signal ends it.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tini \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --user-group --home-dir /var/lib/siglake --create-home siglake
COPY --from=build /out/siglake /out/siglake-query /usr/local/bin/
# The licence, what else siglake is to say, and the notices of those crates.
COPY --from=build /src/LICENSE /src/NOTICE /out/THIRD-PARTY-NOTICES.txt /usr/share/doc/siglake/
USER 10001:10001
WORKDIR /var/lib/siglake
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/siglake"]
