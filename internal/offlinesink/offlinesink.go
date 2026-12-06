package offlinesink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/PL290723/feature-store-distribuido/internal/model"
)

type Uploader interface {
	Put(ctx context.Context, key string, body []byte) error
}

type Config struct {
	MaxRecords    int
	FlushInterval time.Duration
}

type partitionKey struct {
	view      string
	version   int
	entityKey string
	date      string
}

type Sink struct {
	up  Uploader
	cfg Config

	mu      sync.Mutex
	records []*kgo.Record
	groups  map[partitionKey][]model.FeatureVector
	count   int
	files   int64
	invalid int64
}

func New(up Uploader, cfg Config) *Sink {
	return &Sink{up: up, cfg: cfg, groups: map[partitionKey][]model.FeatureVector{}}
}

func (s *Sink) OnPartitionsRevoked(ctx context.Context, cl *kgo.Client, _ map[string][]int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.flushLocked(ctx, cl); err != nil {
		slog.Error("flush durante rebalanceo falló; esos registros se reprocesarán", "err", err)
	}
}

func (s *Sink) Run(ctx context.Context, cl *kgo.Client) error {
	defer cl.AllowRebalance()
	nextFlush := time.Now().Add(s.cfg.FlushInterval)
	for {
		pollCtx, cancel := context.WithDeadline(ctx, nextFlush)
		fetches := cl.PollFetches(pollCtx)
		cancel()
		if fetches.IsClientClosed() || ctx.Err() != nil {
			break
		}
		fetches.EachError(func(topic string, p int32, err error) {
			if errors.Is(err, context.DeadlineExceeded) {
				return
			}
			slog.Error("error de fetch", "topic", topic, "partition", p, "err", err)
		})

		s.mu.Lock()
		fetches.EachRecord(s.addLocked)
		var err error
		if s.count >= s.cfg.MaxRecords || !time.Now().Before(nextFlush) {
			err = s.flushLocked(ctx, cl)
			nextFlush = time.Now().Add(s.cfg.FlushInterval)
		}
		s.mu.Unlock()
		cl.AllowRebalance()
		if err != nil {
			return err
		}
	}
	finalCtx, cancelFinal := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancelFinal()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushLocked(finalCtx, cl)
}

func (s *Sink) addLocked(r *kgo.Record) {
	s.records = append(s.records, r)
	var fv model.FeatureVector
	if err := json.Unmarshal(r.Value, &fv); err != nil {
		s.invalid++
		return
	}
	if err := fv.Validate(); err != nil {
		s.invalid++
		return
	}
	k := partitionKey{
		view:      fv.FeatureView,
		version:   fv.Version,
		entityKey: fv.EntityKey,
		date:      fv.EventTimestamp.UTC().Format(time.DateOnly),
	}
	s.groups[k] = append(s.groups[k], fv)
	s.count++
}

func (s *Sink) flushLocked(ctx context.Context, cl *kgo.Client) error {
	if len(s.records) == 0 {
		return nil
	}

	keys := make([]partitionKey, 0, len(s.groups))
	for k := range s.groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return objectPrefix(keys[i]) < objectPrefix(keys[j]) })

	for _, k := range keys {
		rows := s.groups[k]
		sort.Slice(rows, func(i, j int) bool { return rows[i].EventTimestamp.Before(rows[j].EventTimestamp) })
		body, err := encodeParquet(k.entityKey, rows)
		if err != nil {
			return fmt.Errorf("codificando parquet %s: %w", objectPrefix(k), err)
		}
		key := fmt.Sprintf("%s/part-%s.parquet", objectPrefix(k), uuid.NewString())
		if err := s.up.Put(ctx, key, body); err != nil {
			return fmt.Errorf("subiendo %s: %w", key, err)
		}
		delete(s.groups, k)
		s.files++
		slog.Info("parquet escrito", "objeto", key, "filas", len(rows), "bytes", len(body))
	}

	if err := cl.CommitRecords(ctx, s.records...); err != nil {
		return fmt.Errorf("confirmando offsets: %w", err)
	}
	slog.Info("flush completado", "registros", len(s.records), "archivos_totales", s.files, "invalidos", s.invalid)
	s.records = s.records[:0]
	s.count = 0
	return nil
}

func objectPrefix(k partitionKey) string {
	return fmt.Sprintf("%s/v%d/date=%s", k.view, k.version, k.date)
}
