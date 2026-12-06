# Feature Store distribuido (online y offline)

Feature Store con Redpanda, Go, Valkey, MinIO, DuckDB, PostgreSQL y gRPC.

## Requisitos
- Docker Desktop (WSL 2)
- Go 1.24+, protoc, Python 3.12

## Levantar la infraestructura
    copy .env.example .env
    docker compose up -d

## Fase 2: streaming y escritura dual

    raw-events -> stream-processor -> computed-features -> online-sink  -> Valkey
                                                        -> offline-sink -> MinIO (Parquet)

| Componente | Qué hace |
| --- | --- |
| `cmd/stream-processor` | Ventana deslizante de 15 min por usuario sobre `event_timestamp`; acepta eventos tardíos hasta 5 min. |
| `cmd/online-sink` | `HSET` + `EXPIRE` atómicos (Lua) en `fv:{nombre}:{version}:{entity_id}`; nunca pisa un vector más nuevo. |
| `cmd/offline-sink` | Micro-lotes (10,000 eventos o 30 s) a `s3://offline-store/{nombre}/v{version}/date=YYYY-MM-DD/part-{uuid}.parquet`. |

Todos los workers son at-least-once: confirman offsets solo después de escribir.

### Ejecutar

    docker exec fs-postgres psql -U feature_store -d feature_registry -f /docker-entrypoint-initdb.d/002_seed_user_tx_metrics.sql
    go run ./cmd/stream-processor
    go run ./cmd/online-sink
    go run ./cmd/offline-sink
    python scripts/event_generator.py --users 50 --rate 20 --duration 120

### Variables de entorno (valores por defecto)

| Variable | Default | Worker |
| --- | --- | --- |
| `KAFKA_BROKERS` | `localhost:19092` | todos |
| `WINDOW_SIZE` / `ALLOWED_LATENESS` | `15m` / `5m` | stream-processor |
| `POSTGRES_DSN` | `postgres://feature_store:feature_store@localhost:5432/feature_registry` | online-sink |
| `REDIS_ADDR` | `localhost:6379` | online-sink |
| `S3_ENDPOINT` / `S3_BUCKET` | `http://localhost:9000` / `offline-store` | offline-sink |
| `FLUSH_MAX_RECORDS` / `FLUSH_INTERVAL` | `10000` / `30s` | offline-sink |

### Pruebas

    go test ./...

`test/e2e` levanta Kafka, Valkey y S3 falsos en memoria: no necesita Docker.
