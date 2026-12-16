# rotel-collector — ultra-slim runtime image (prebuilt, no Rust toolchain).
#
# This image does NOT compile anything. The build context must contain the
# prebuilt, stripped release binary for each target architecture, e.g. as
# assembled by the "docker" job in .github/workflows/release.yml:
#
#   docker-ctx/Dockerfile                 (this file, copied in)
#   docker-ctx/amd64/rotel-collector      (x86_64-unknown-linux-gnu)
#   docker-ctx/arm64/rotel-collector      (aarch64-unknown-linux-gnu)
#
# Base: gcr.io/distroless/cc-debian12:nonroot (~20 MB) — includes glibc
# (the "cc" variant) and runs as nonroot user 65532. No shell, no package
# manager, no extra packages required.
#
# Build the multi-arch image:
#
#   docker buildx build --platform linux/amd64,linux/arm64 \
#     -t ehlers320/rotel-collector:latest docker-ctx/

FROM gcr.io/distroless/cc-debian12:nonroot

ARG TARGETARCH

COPY ${TARGETARCH}/rotel-collector /usr/local/bin/rotel-collector

EXPOSE 4317 4318 8889

ENTRYPOINT ["/usr/local/bin/rotel-collector"]

CMD ["--grpc-listen", "0.0.0.0:4317", "--http-listen", "0.0.0.0:4318", "--prom-listen", "0.0.0.0:8889"]
