package registry

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type viewKey struct {
	name    string
	version int
}

type TTLCache struct {
	pool *pgxpool.Pool
	mu   sync.RWMutex
	ttls map[viewKey]time.Duration
}

func NewTTLCache(ctx context.Context, pool *pgxpool.Pool) (*TTLCache, error) {
	c := &TTLCache{pool: pool, ttls: map[viewKey]time.Duration{}}
	if err := c.Refresh(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *TTLCache) Refresh(ctx context.Context) error {
	rows, err := c.pool.Query(ctx, `SELECT name, version, ttl_seconds FROM feature_views`)
	if err != nil {
		return fmt.Errorf("consultando feature_views: %w", err)
	}
	defer rows.Close()

	next := map[viewKey]time.Duration{}
	for rows.Next() {
		var k viewKey
		var ttl int
		if err := rows.Scan(&k.name, &k.version, &ttl); err != nil {
			return fmt.Errorf("leyendo feature_views: %w", err)
		}
		next[k] = time.Duration(ttl) * time.Second
	}
	if err := rows.Err(); err != nil {
		return err
	}

	c.mu.Lock()
	c.ttls = next
	c.mu.Unlock()
	return nil
}

func (c *TTLCache) RefreshLoop(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := c.Refresh(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("no se pudo refrescar el registry; se conserva la caché", "err", err)
			}
		}
	}
}

func (c *TTLCache) TTL(name string, version int) (time.Duration, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ttl, ok := c.ttls[viewKey{name, version}]
	return ttl, ok
}
