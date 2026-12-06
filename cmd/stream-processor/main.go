package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/PL290723/feature-store-distribuido/internal/config"
	"github.com/PL290723/feature-store-distribuido/internal/processor"
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	brokers := config.List("KAFKA_BROKERS", "localhost:19092")
	inTopic := config.String("INPUT_TOPIC", "raw-events")
	cfg := processor.Config{
		OutputTopic: config.String("OUTPUT_TOPIC", "computed-features"),
		FeatureView: config.String("FEATURE_VIEW", "user_tx_metrics"),
		Version:     config.Int("FEATURE_VIEW_VERSION", 1),
		EntityKey:   config.String("ENTITY_KEY", "user_id"),
		WindowSize:  config.Duration("WINDOW_SIZE", 15*time.Minute),
		Lateness:    config.Duration("ALLOWED_LATENESS", 5*time.Minute),
		IdleTTL:     config.Duration("STATE_IDLE_TTL", time.Hour),
		StatsEvery:  config.Duration("STATS_EVERY", 30*time.Second),
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(config.String("CONSUMER_GROUP", "stream-processor")),
		kgo.ConsumeTopics(inTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.ProducerLinger(5*time.Millisecond),
	)
	if err != nil {
		slog.Error("no se pudo crear el cliente Kafka", "err", err)
		os.Exit(1)
	}
	defer cl.Close()

	slog.Info("stream-processor iniciado", "brokers", brokers, "entrada", inTopic,
		"salida", cfg.OutputTopic, "feature_view", cfg.FeatureView, "ventana", cfg.WindowSize)

	if err := processor.Run(ctx, cl, cfg); err != nil {
		slog.Error("stream-processor detenido por error", "err", err)
		cl.Close()
		os.Exit(1)
	}
	slog.Info("stream-processor detenido")
}
