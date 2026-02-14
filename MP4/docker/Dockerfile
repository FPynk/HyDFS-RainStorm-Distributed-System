# syntax=docker/dockerfile:1.7
ARG GO_VERSION=1.25
FROM golang:${GO_VERSION}-bookworm AS builder

WORKDIR /src

# Pull module metadata first for better layer caching
COPY go.mod ./
RUN go mod download

# Bring in the rest of the source
COPY . .

# Build statically linked binary for linux/amd64
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/mp4 ./...

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /out/mp4 /usr/local/bin/mp4

EXPOSE 8888/udp
EXPOSE 8889/tcp

ENTRYPOINT ["/usr/local/bin/mp4"]
