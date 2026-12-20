# syntax=docker/dockerfile:1

# --- Build stage -------------------------------------------------------------
FROM golang:1.26-alpine AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/server ./cmd/server \
    && mkdir -p /out/data

# --- Runtime stage -----------------------------------------------------------
FROM alpine:3.20

RUN addgroup -S app && adduser -S -G app app

WORKDIR /app
COPY --from=build /out/server /app/server
COPY --from=build --chown=app:app /out/data /data

USER app

ENV ADDR=:8080 \
    DB_PATH=/data/go-queue.db \
    WORKERS=4 \
    QUEUE_SIZE=1024 \
    MAX_ATTEMPTS=5 \
    RATE_LIMIT_RPS=100 \
    SHUTDOWN_TIMEOUT=10s

EXPOSE 8080

ENTRYPOINT ["/app/server"]
