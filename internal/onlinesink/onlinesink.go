package onlinesink

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/PL290723/feature-store-distribuido/internal/model"
)

const EventTSField = "_event_ts"

var upsertScript = redis.NewScript(`
local cur = redis.call('HGET', KEYS[1], '` + EventTSField + `')
if cur and tonumber(cur) > tonumber(ARGV[1]) then
  return 0
end
redis.call('HSET', KEYS[1], '` + EventTSField + `', ARGV[1], unpack(ARGV, 3))
if tonumber(ARGV[2]) > 0 then
  redis.call('EXPIRE', KEYS[1], ARGV[2])
end
return 1
`)

type TTLResolver interface {
	TTL(featureView string, version int) (time.Duration, bool)
}

func Run(ctx context.Context, cl *kgo.Client, rdb redis.UniversalClient, ttls TTLResolver, statsEvery time.Duration) error {
	if err := upsertScript.Load(ctx, rdb).Err(); err != nil {
		return fmt.Errorf("cargando script Lua: %w", err)
	}

	var written, stale, unregistered, invalid int64
	lastStats := time.Now()

	for {
		fetches := cl.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			slog.Error("error de fetch", "topic", topic, "partition", p, "err", err)
		})

		pipe := rdb.Pipeline()
		var cmds []*redis.Cmd
		fetches.EachRecord(func(r *kgo.Record) {
			var fv model.FeatureVector
			if err := json.Unmarshal(r.Value, &fv); err != nil {
				invalid++
				return
			}
			if err := fv.Validate(); err != nil {
				invalid++
				return
			}
			ttl, ok := ttls.TTL(fv.FeatureView, fv.Version)
			if !ok {
				unregistered++
				slog.Warn("feature view no registrada; se ignora", "feature_view", fv.FeatureView, "version", fv.Version)
				return
			}
			args := make([]any, 0, 2+2*len(fv.Features))
			args = append(args, fv.EventTimestamp.UnixMicro(), int64(ttl/time.Second))
			for name, val := range fv.Features {
				args = append(args, name, val)
			}
			cmds = append(cmds, upsertScript.EvalSha(ctx, pipe, []string{fv.OnlineKey()}, args...))
		})

		if len(cmds) > 0 {
			if _, err := pipe.Exec(ctx); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("ejecutando pipeline: %w", err)
			}
			for _, c := range cmds {
				if n, _ := c.Int64(); n == 1 {
					written++
				} else {
					stale++
				}
			}
		}
		if err := cl.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			slog.Error("no se pudieron confirmar offsets", "err", err)
		}

		if time.Since(lastStats) >= statsEvery {
			slog.Info("stats", "escritos", written, "obsoletos_ignorados", stale,
				"no_registrados", unregistered, "invalidos", invalid)
			lastStats = time.Now()
		}
	}
}
