# =========================
# build stage
# =========================
FROM golang:1.22-alpine AS builder

WORKDIR /app

RUN apk add --no-cache git ca-certificates

# Кеш модулів
COPY go.mod go.sum ./
RUN go mod download

# Код
COPY . .

# Збірка (статично)
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o orchestrator ./cmd/orchestrator


# =========================
# runtime stage
# =========================
FROM alpine:3.19

WORKDIR /app

# CA certs (для TLS Kafka/Postgres якщо знадобиться)
RUN apk add --no-cache ca-certificates

# Non-root user
RUN addgroup -S app && adduser -S app -G app

# Бінарник
COPY --from=builder /app/orchestrator /app/orchestrator

USER app

# Оркестратор не зобов'язаний відкривати порт.
# Якщо ти додаси /metrics або /health — тоді EXPOSE додаси в compose.
# EXPOSE 8081

ENTRYPOINT ["/app/orchestrator"]
