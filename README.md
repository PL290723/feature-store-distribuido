# Feature Store distribuido (online y offline)

Feature Store de costo cero con Redpanda, Go, Valkey, MinIO, DuckDB, PostgreSQL y gRPC.

## Requisitos
- Docker Desktop (WSL 2)
- Go 1.22+, protoc, Python 3.12

## Levantar la infraestructura
    copy .env.example .env
    docker compose up -d
