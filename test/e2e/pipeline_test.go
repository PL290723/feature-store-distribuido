package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/PL290723/feature-store-distribuido/internal/model"
	"github.com/PL290723/feature-store-distribuido/internal/offlinesink"
	"github.com/PL290723/feature-store-distribuido/internal/onlinesink"
	"github.com/PL290723/feature-store-distribuido/internal/processor"
)

var t0 = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

type staticTTL map[string]time.Duration

func (s staticTTL) TTL(name string, version int) (time.Duration, bool) {
	ttl, ok := s[name+":"+strconv.Itoa(version)]
	return ttl, ok
}

type memUploader struct {
	mu    sync.Mutex
	files map[string][]byte
}

func (m *memUploader) Put(_ context.Context, key string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.files[key] = append([]byte(nil), body...)
	return nil
}

func (m *memUploader) snapshot() map[string][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string][]byte, len(m.files))
	for k, v := range m.files {
		out[k] = v
	}
	return out
}

func newClient(t *testing.T, addrs []string, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(addrs...)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func consumer(group, topic string, extra ...kgo.Opt) []kgo.Opt {
	return append([]kgo.Opt{
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	}, extra...)
}

func TestPipeline(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "raw-events", "computed-features"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	addrs := cluster.ListenAddrs()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	run := func(name string, fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		}()
	}

	procCl := newClient(t, addrs, consumer("stream-processor", "raw-events")...)
	run("processor", func() error {
		return processor.Run(ctx, procCl, processor.Config{
			OutputTopic: "computed-features", FeatureView: "user_tx_metrics", Version: 1,
			EntityKey: "user_id", WindowSize: 15 * time.Minute, Lateness: 5 * time.Minute,
			IdleTTL: time.Hour, StatsEvery: time.Hour,
		})
	})

	onlineCl := newClient(t, addrs, consumer("online-sink", "computed-features")...)
	run("online-sink", func() error {
		return onlinesink.Run(ctx, onlineCl, rdb, staticTTL{"user_tx_metrics:1": 900 * time.Second}, time.Hour)
	})

	up := &memUploader{files: map[string][]byte{}}
	sink := offlinesink.New(up, offlinesink.Config{MaxRecords: 1000, FlushInterval: 200 * time.Millisecond})
	offlineCl := newClient(t, addrs, consumer("offline-sink", "computed-features",
		kgo.BlockRebalanceOnPoll(), kgo.OnPartitionsRevoked(sink.OnPartitionsRevoked))...)
	run("offline-sink", func() error { return sink.Run(ctx, offlineCl) })

	events := []struct {
		user   string
		minute int
		amount float64
	}{
		{"user_a", 0, 10}, {"user_a", 5, 20}, {"user_a", 10, 30},
		{"user_a", 8, 5}, {"user_a", 1, 100}, {"user_a", 14, 40},
		{"user_b", 3, 50},
		{"user_c", 0, 1}, {"user_c", 0, 1}, {"user_c", 0, 1}, // mismo timestamp
	}
	var recs []*kgo.Record
	for i, e := range events {
		b, _ := json.Marshal(model.RawEvent{
			EventID: strconv.Itoa(i), UserID: e.user, Amount: e.amount,
			EventTimestamp: t0.Add(time.Duration(e.minute) * time.Minute),
		})
		recs = append(recs, &kgo.Record{Topic: "raw-events", Key: []byte(e.user), Value: b})
	}
	recs = append(recs, &kgo.Record{Topic: "raw-events", Key: []byte("x"), Value: []byte("{no es json")})
	prod := newClient(t, addrs)
	if err := prod.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(20 * time.Second)
	var rows int64
	for time.Now().Before(deadline) {
		rows = 0
		for _, body := range up.snapshot() {
			rows += countRows(t, body)
		}
		ts, _ := rdb.HGet(ctx, "fv:user_tx_metrics:1:user_a", onlinesink.EventTSField).Int64()
		if rows == 9 && ts == t0.Add(14*time.Minute).UnixMicro() {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	if rows != 9 {
		t.Fatalf("filas en el offline store = %d, esperaba 9", rows)
	}
	for key := range up.snapshot() {
		if !strings.HasPrefix(key, "user_tx_metrics/v1/date=2026-12-05/part-") || !strings.HasSuffix(key, ".parquet") {
			t.Errorf("ruta de objeto inesperada: %s", key)
		}
	}

	assertFloat(t, "tx_count_15m", mr.HGet("fv:user_tx_metrics:1:user_a", "tx_count_15m"), 5)
	assertFloat(t, "sum_amount_15m", mr.HGet("fv:user_tx_metrics:1:user_a", "sum_amount_15m"), 105)
	assertFloat(t, "avg_amount_15m", mr.HGet("fv:user_tx_metrics:1:user_a", "avg_amount_15m"), 21)
	if ttl := mr.TTL("fv:user_tx_metrics:1:user_a"); ttl != 900*time.Second {
		t.Errorf("TTL = %v, esperaba 15m", ttl)
	}
	assertFloat(t, "user_b tx_count_15m", mr.HGet("fv:user_tx_metrics:1:user_b", "tx_count_15m"), 1)
	assertFloat(t, "user_c tx_count_15m", mr.HGet("fv:user_tx_metrics:1:user_c", "tx_count_15m"), 3)

	if dir := os.Getenv("E2E_DUMP_DIR"); dir != "" {
		for key, body := range up.snapshot() {
			p := filepath.Join(dir, filepath.FromSlash(key))
			_ = os.MkdirAll(filepath.Dir(p), 0o755)
			_ = os.WriteFile(p, body, 0o644)
		}
	}
}

func countRows(t *testing.T, body []byte) int64 {
	t.Helper()
	tbl, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(body),
		parquet.NewReaderProperties(memory.DefaultAllocator), pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatalf("leyendo parquet: %v", err)
	}
	defer tbl.Release()
	want := []string{"user_id", "event_timestamp", "created_timestamp", "avg_amount_15m", "sum_amount_15m", "tx_count_15m"}
	for i, name := range want {
		if got := tbl.Schema().Field(i).Name; got != name {
			t.Fatalf("columna %d = %q, esperaba %q", i, got, name)
		}
	}
	return tbl.NumRows()
}

func assertFloat(t *testing.T, name, got string, want float64) {
	t.Helper()
	v, err := strconv.ParseFloat(got, 64)
	if err != nil || math.Abs(v-want) > 1e-9 {
		t.Errorf("%s = %q, esperaba %v", name, got, want)
	}
}