# syntax=docker/dockerfile:1
FROM rust:1.99-slim-bookworm AS builder

RUN apt-get update &&  \
    apt-get install -y protobuf-compiler && \
    apt-get install -y build-essential libssl-dev openssl pkg-config

WORKDIR /src/dshackle

ARG TARGETARCH

# The sources (including .git, which the build script reads the commit from) are mounted only for the build, so they
# never become a layer. The mount is read-only, so the build goes to a cache dir, and the binary is copied out of it
# in the same step because a cache mount isn't a part of the image.
# Docker shares a cache mount between the platforms, so the target dir has its own one for each architecture. Otherwise,
# a parallel build for another platform could replace the binary before it's copied.
# On arm64 the kernel page may be 4K, 16K or 64K, and jemalloc, which by default takes the page size of the build host,
# aborts if the actual one is larger. So it's built for the largest (2^16), which works with the smaller ones too.
RUN --mount=type=bind,target=/src/dshackle \
    --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,id=dshackle-target-${TARGETARCH},target=/build/target \
    if [ "$TARGETARCH" = "arm64" ]; then export JEMALLOC_SYS_WITH_LG_PAGE=16; fi && \
    CARGO_TARGET_DIR=/build/target cargo build --release --locked && \
    cp /build/target/release/dshackle /opt/dshackle

# It has glibc and the CA certificates (TLS is made by rustls, which reads them as the native roots), but no shell or
# package manager. It must be the same Debian release as the builder, since the binary is linked to its glibc.
FROM gcr.io/distroless/cc-debian12

COPY --from=builder /opt/dshackle /opt/

# gRPC (2449), JSON RPC proxy (8545), and the internal access port (2448)
EXPOSE 2448 2449 8545

# dshackle looks up dshackle.yaml in the working dir; matches the `-v $(pwd):/etc/dshackle` run example
WORKDIR /etc/dshackle

ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8
ENTRYPOINT ["/opt/dshackle"]
