# syntax=docker/dockerfile:1.7
#
# Walera — PostgreSQL CDC over SSE.
#
# Multi-stage build:
#   Stage 1: golang:1.26.12-alpine → static binary with CGO disabled.
#   Stage 2: gcr.io/distroless/static-debian12:nonroot → ca-certificates,
#            /etc/passwd, /etc/group, timezone db — everything a static Go
#            binary actually needs. Runs as UID 65532 (nonroot:nonroot).
#
# Build: docker build -t walera:dev .
# Optional VERSION baked in via -X main.version:
#   docker build --build-arg VERSION=v1.0.0 -t walera:v1.0.0 .
#
# Target image size: ≤ 25 MB.
#
# DO NOT use `FROM scratch` — lacks ca-certificates so the auth-backend HTTPS
# call would fail. distroless/static-debian12 ships the minimum runtime files
# (ca-certificates, /etc/passwd, /etc/group, tzdata).

FROM golang:1.26.12-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS build
WORKDIR /src

# Cache go.mod / go.sum as a separate layer so source-only edits don't bust
# the module download cache.
COPY go.mod go.sum ./
RUN go mod download

# Now bring in the source. Only the production-binary tree — cmd/ + internal/.
# The .dockerignore additionally excludes test/, deploy/, *.md, etc.
COPY cmd ./cmd
COPY internal ./internal

ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build \
    -ldflags="-s -w -X main.version=${VERSION}" \
    -trimpath \
    -o /out/cdc-sse \
    ./cmd/cdc-sse

# --- Runtime stage: distroless static, nonroot user.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/cdc-sse /cdc-sse
# Where Walera looks for walera.toml.
WORKDIR /walera
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/cdc-sse"]
