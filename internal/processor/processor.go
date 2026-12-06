package processor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/PL290723/feature-store-distribuido/internal/model"
	"github.com/PL290723/feature-store-distribuido/internal/window"
)

type Config struct {
	OutputTopic string
	FeatureView string
	Version     int
	EntityKey   string
	WindowSize  time.Duration
	Lateness    time.Duration
	IdleTTL     time.Duration
	StatsEvery  time.Duration
}

func featureNames(size time.Duration) (count, sum, avg string) {
	suffix := durationSuffix(size)
	return "tx_count_" + suffix, "sum_amount_" + suffix, "avg_amount_" + suffix
}

func durationSuffix(d time.Duration) string {
	switch {
	case d%time.Hour == 0:
		return fmt.Sprintf("%dh", d/time.Hour)
	case d%time.Minute == 0:
		return fmt.Sprintf("%dm", d/time.Minute)
	default:
		return fmt.Sprintf("%ds", d/time.Second)
	}
}

func Run(ctx context.Context, cl *kgo.Client, cfg Config) error {
	store := window.NewStore(cfg.WindowSize, cfg.Lateness)
	countName, sumName, avgName := featureNames(cfg.WindowSize)

	var processed, late, invalid int64
	lastStats := time.Now()
	lastSweep := time.Now()

	for {
		fetches := cl.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			slog.Error("error de fetch", "topic", topic, "partition", p, "err", err)
		})

		var out []*kgo.Record
		fetches.EachRecord(func(r *kgo.Record) {
			var ev model.RawEvent
			if err := json.Unmarshal(r.Value, &ev); err != nil {
				invalid++
				slog.Warn("evento con JSON inválido", "offset", r.Offset, "err", err)
				return
			}
			if err := ev.Validate(); err != nil {
				invalid++
				slog.Warn("evento inválido", "offset", r.Offset, "err", err)
				return
			}
			now := time.Now().UTC()
			agg, err := store.Add(ev.UserID, ev.EventTimestamp, ev.Amount, now)
			if errors.Is(err, window.ErrTooLate) {
				late++
				return
			}
			fv := model.FeatureVector{
				FeatureView:      cfg.FeatureView,
				Version:          cfg.Version,
				EntityKey:        cfg.EntityKey,
				EntityID:         ev.UserID,
				EventTimestamp:   ev.EventTimestamp.UTC(),
				CreatedTimestamp: now,
				Features: map[string]float64{
					countName: float64(agg.Count),
					sumName:   agg.Sum,
					avgName:   agg.Avg,
				},
			}
			b, err := json.Marshal(fv)
			if err != nil {
				invalid++
				slog.Error("no se pudo serializar el vector", "err", err)
				return
			}
			out = append(out, &kgo.Record{Topic: cfg.OutputTopic, Key: []byte(ev.UserID), Value: b})
			processed++
		})

		if len(out) > 0 {
			if err := cl.ProduceSync(ctx, out...).FirstErr(); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				// Sin commit: al reiniciar se reprocesa desde el último offset confirmado.
				return fmt.Errorf("publicando en %s: %w", cfg.OutputTopic, err)
			}
		}
		if err := cl.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			slog.Error("no se pudieron confirmar offsets", "err", err)
		}

		if time.Since(lastSweep) > time.Minute {
			if n := store.Sweep(time.Now(), cfg.IdleTTL); n > 0 {
				slog.Info("estado liberado de entidades inactivas", "entidades", n)
			}
			lastSweep = time.Now()
		}
		if time.Since(lastStats) >= cfg.StatsEvery {
			slog.Info("stats", "procesados", processed, "tardios_descartados", late,
				"invalidos", invalid, "entidades_en_memoria", store.Len())
			lastStats = time.Now()
		}
	}
}
