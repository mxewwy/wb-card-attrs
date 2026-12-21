FROM debian:bookworm-slim AS buildenv
RUN apt-get update && apt-get install -y --no-install-recommends \
    g++ make pkg-config libgrpc++-dev libprotobuf-dev protobuf-compiler \
    protobuf-compiler-grpc zlib1g-dev nlohmann-json3-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY proto/core/v1/core.proto proto/core/v1/core.proto
COPY core/ core/

FROM buildenv AS test
RUN apt-get update && apt-get install -y --no-install-recommends clang-tidy \
    && rm -rf /var/lib/apt/lists/*
RUN make -f core/Makefile -j2 server unit && make -f core/Makefile lint

FROM buildenv AS build
RUN make -f core/Makefile -j2 server

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends libgrpc++1.51 libprotobuf32 zlib1g \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -o 65532 -g 65532 /data/snapshots
COPY --from=build /src/core/build/card-attrs-core /usr/local/bin/card-attrs-core
USER 65532:65532
EXPOSE 9090
ENTRYPOINT ["/usr/local/bin/card-attrs-core"]
