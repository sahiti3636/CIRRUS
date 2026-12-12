# Builds the pinned MinIO test server from source. Used by
# scripts/s3-test-server.sh --docker, which passes every build arg; the base
# images arrive pinned by digest, and the build refuses to run if the tag no
# longer points at the pinned commit.
ARG GO_IMAGE
ARG RUNTIME_IMAGE

FROM ${GO_IMAGE} AS build
ARG MINIO_TAG
ARG MINIO_COMMIT
ARG MINIO_LDFLAGS
RUN git clone --quiet --depth 1 --branch "${MINIO_TAG}" https://github.com/minio/minio /src \
 && test "$(git -C /src rev-parse HEAD)" = "${MINIO_COMMIT}"
WORKDIR /src
# The image's Go is exactly the tag's toolchain (go1.24.8): never download another.
RUN CGO_ENABLED=0 GOTOOLCHAIN=local go build -trimpath -ldflags "${MINIO_LDFLAGS}" -o /minio .

FROM ${RUNTIME_IMAGE}
COPY --from=build /minio /usr/local/bin/minio
ENTRYPOINT ["minio"]
