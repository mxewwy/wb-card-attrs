# Debian's signed, dated archive locks the whole compiler/protobuf/gRPC dependency graph.
# The base digest is the multi-platform bookworm-slim image built on 2026-12-18.
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS base
RUN rm /etc/apt/sources.list.d/debian.sources \
 && printf '%s\n' \
   'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/20261218T000000Z/ bookworm main' \
   'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian-security/20261218T000000Z/ bookworm-security main' \
   > /etc/apt/sources.list \
 && printf 'Acquire::Retries "4";\n' > /etc/apt/apt.conf.d/80-snapshot-retries

FROM base AS buildenv
RUN apt-get update && apt-get install -y --no-install-recommends \
    g++-12 make pkg-config libgrpc++-dev libprotobuf-dev protobuf-compiler \
    protobuf-compiler-grpc zlib1g-dev nlohmann-json3-dev \
    && rm -rf /var/lib/apt/lists/*
ENV CXX=g++-12
WORKDIR /src
COPY proto/core/v1/core.proto proto/core/v1/core.proto
COPY core/ core/

FROM buildenv AS test
RUN apt-get update && apt-get install -y --no-install-recommends clang-tidy \
    && rm -rf /var/lib/apt/lists/*
RUN g++-12 --version && clang-tidy --version && protoc --version \
    && pkg-config --modversion grpc++ protobuf \
    && make -f core/Makefile -j2 server unit && make -f core/Makefile lint

FROM buildenv AS instrumented
RUN make -f core/Makefile -j2 BUILD=core/coverage-build CXXFLAGS='-O0 -g --coverage' unit \
    && mkdir /report && cd /report \
    && for unit in /src/core/coverage-build/*.gcno; do gcov-12 --json-format "$unit" >/dev/null || exit 1; done
FROM scratch AS coverage-report
COPY --from=instrumented /report/ /

FROM buildenv AS build
RUN make -f core/Makefile -j2 server && strip --strip-unneeded core/build/card-attrs-core

FROM base AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends libgrpc++1.51 libprotobuf32 zlib1g \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -o 65532 -g 65532 /data/snapshots
COPY --from=build /src/core/build/card-attrs-core /usr/local/bin/card-attrs-core
USER 65532:65532
EXPOSE 9090
ENTRYPOINT ["/usr/local/bin/card-attrs-core"]
