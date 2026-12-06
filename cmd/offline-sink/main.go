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
	"github.com/PL290723/feature-store-distribuido/internal/offlinesink"
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	bucket := config.String("S3_BUCKET", "offline-store")
	up := offlinesink.NewS3Uploader(
		config.String("S3_ENDPOINT", "http://localhost:9000"),
		config.String("S3_REGION", "us-east-1"),
		config.String("S3_ACCESS_KEY", "minioadmin"),
		config.String("S3_SECRET_KEY", "minioadmin123"),
		bucket,
	)
	sink := offlinesink.New(up, offlinesink.Config{
		MaxRecords:    config.Int("FLUSH_MAX_RECORDS", 10_000),
		FlushInterval: config.Duration("FLUSH_INTERVAL", 30*time.Second),
	})

	brokers := config.List("KAFKA_BROKERS", "localhost:19092")
	topic := config.String("INPUT_TOPIC", "computed-features")
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(config.String("CONSUMER_GROUP", "offline-sink")),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsRevoked(sink.OnPartitionsRevoked),
	)
	if err != nil {
		slog.Error("no se pudo crear el cliente Kafka", "err", err)
		os.Exit(1)
	}

	slog.Info("offline-sink iniciado", "brokers", brokers, "entrada", topic, "bucket", bucket)
	if err := sink.Run(ctx, cl); err != nil {
		slog.Error("offline-sink detenido por error", "err", err)
		cl.Close()
		os.Exit(1)
	}
	cl.Close()
	slog.Info("offline-sink detenido")
}
