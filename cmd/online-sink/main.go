package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/PL290723/feature-store-distribuido/internal/config"
	"github.com/PL290723/feature-store-distribuido/internal/onlinesink"
	"github.com/PL290723/feature-store-distribuido/internal/registry"
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx); err != nil {
		slog.Error("online-sink detenido por error", "err", err)
		os.Exit(1)
	}
	slog.Info("online-sink detenido")
}

func run(ctx context.Context) error {
	pool, err := pgxpool.New(ctx, config.String("POSTGRES_DSN",
		"postgres://feature_store:feature_store@localhost:5432/feature_registry"))
	if err != nil {
		return err
	}
	defer pool.Close()

	ttls, err := registry.NewTTLCache(ctx, pool)
	if err != nil {
		return err
	}
	go ttls.RefreshLoop(ctx, config.Duration("REGISTRY_REFRESH", 30*time.Second))

	rdb := redis.NewClient(&redis.Options{
		Addr:     config.String("REDIS_ADDR", "localhost:6379"),
		Password: config.String("REDIS_PASSWORD", ""),
	})
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		return err
	}

	brokers := config.List("KAFKA_BROKERS", "localhost:19092")
	topic := config.String("INPUT_TOPIC", "computed-features")
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(config.String("CONSUMER_GROUP", "online-sink")),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return err
	}
	defer cl.Close()

	slog.Info("online-sink iniciado", "brokers", brokers, "entrada", topic)
	return onlinesink.Run(ctx, cl, rdb, ttls, config.Duration("STATS_EVERY", 30*time.Second))
}
