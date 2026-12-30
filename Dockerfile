# One image per binary: docker build --build-arg CMD=gateway .
# Cross-compiles on the build platform, so multi-arch images do not need emulation.
FROM --platform=$BUILDPLATFORM golang:1.27.5 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG CMD
ARG TARGETOS
ARG TARGETARCH
ARG GOFIPS140=""
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH GOFIPS140=${GOFIPS140} \
    go build -trimpath -buildvcs=false -ldflags="-s -w -buildid=" -o /out/app ./cmd/${CMD}

FROM gcr.io/distroless/static-debian12:nonroot
ARG CMD
LABEL org.opencontainers.image.source="https://github.com/conduktor/http-over-kafka" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.description="http-over-kafka ${CMD}"
# 0555 root:root allows both Kubernetes numeric UID 65532 and OpenShift restricted-v2 arbitrary UIDs (GID 0) to execute /app without write access.
COPY --from=build --chown=0:0 --chmod=0555 /out/app /app
USER 65532:65532
ENTRYPOINT ["/app"]
