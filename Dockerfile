# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.23-alpine AS builder
WORKDIR /src

ARG TARGETOS
ARG TARGETARCH

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="-s -w" -o /out/quorumdb ./cmd/quorumdb && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="-s -w" -o /out/quorumctl ./cmd/quorumctl

FROM alpine:3.20

RUN apk add --no-cache ca-certificates curl \
    && addgroup -g 1000 quorum \
    && adduser -D -u 1000 -G quorum quorum \
    && mkdir -p /var/lib/quorumdb \
    && chown -R quorum:quorum /var/lib/quorumdb

COPY --from=builder /out/quorumdb /usr/local/bin/quorumdb
COPY --from=builder /out/quorumctl /usr/local/bin/quorumctl

USER quorum
WORKDIR /var/lib/quorumdb

EXPOSE 8081 7001

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD curl -fsS http://127.0.0.1:8081/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/quorumdb"]
