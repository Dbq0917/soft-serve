package webhook

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/log/v2"
	"github.com/charmbracelet/soft-serve/pkg/config"
	"github.com/charmbracelet/soft-serve/pkg/db"
	"github.com/charmbracelet/soft-serve/pkg/db/migrate"
	"github.com/charmbracelet/soft-serve/pkg/store"
	"github.com/charmbracelet/soft-serve/pkg/store/database"
	_ "modernc.org/sqlite"
)

type queuedTestEvent struct {
	RepoID    int64 `json:"-"`
	EventType Event `json:"-"`
	Seq       int   `json:"seq"`
}

func (e queuedTestEvent) Event() Event        { return e.EventType }
func (e queuedTestEvent) RepositoryID() int64 { return e.RepoID }

type queuedTestBackend struct {
	ctx     context.Context
	db      *db.DB
	store   store.Store
	repoID  int64
	slowID  int64
	fastID  int64
	mu      sync.Mutex
	slowSeq []int
	fastSeq []int
}

func newQueuedTestBackend(t *testing.T) *queuedTestBackend {
	t.Helper()

	cfg := config.DefaultConfig()
	cfg.DataPath = t.TempDir()
	cfg.DB.Driver = "sqlite"
	cfg.DB.DataSource = cfg.DataPath + "/test.db"

	ctx := context.Background()
	ctx = config.WithContext(ctx, cfg)
	ctx = log.WithContext(ctx, log.New(io.Discard))

	dbx, err := db.Open(ctx, cfg.DB.Driver, cfg.DB.DataSource)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dbx.Close() }) //nolint:errcheck

	if err := migrate.Migrate(ctx, dbx); err != nil {
		t.Fatal(err)
	}

	datastore := database.New(ctx, dbx)
	ctx = db.WithContext(ctx, dbx)
	ctx = store.WithContext(ctx, datastore)
	if err := datastore.CreateRepo(ctx, dbx, "queued", 1, "", "", false, false, false); err != nil {
		t.Fatal(err)
	}
	repo, err := datastore.GetRepoByName(ctx, dbx, "queued")
	if err != nil {
		t.Fatal(err)
	}

	tb := &queuedTestBackend{
		ctx:    ctx,
		db:     dbx,
		store:  datastore,
		repoID: repo.ID,
	}

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(250 * time.Millisecond)
		var body struct {
			Seq int `json:"seq"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		tb.mu.Lock()
		tb.slowSeq = append(tb.slowSeq, body.Seq)
		tb.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(slow.Close)

	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Seq int `json:"seq"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		tb.mu.Lock()
		tb.fastSeq = append(tb.fastSeq, body.Seq)
		tb.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(fast.Close)

	tb.slowID = tb.createWebhook(t, slow.URL)
	tb.fastID = tb.createWebhook(t, fast.URL)
	return tb
}

func (tb *queuedTestBackend) createWebhook(t *testing.T, url string) int64 {
	t.Helper()

	var id int64
	err := tb.db.TransactionContext(tb.ctx, func(tx *db.Tx) error {
		var err error
		id, err = tb.store.CreateWebhook(tb.ctx, tx, tb.repoID, url, "", int(ContentTypeJSON), true)
		if err != nil {
			return err
		}
		return tb.store.CreateWebhookEvents(tb.ctx, tx, id, []int{int(EventPush)})
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (tb *queuedTestBackend) queueLen(t *testing.T) int {
	t.Helper()
	var n int
	if err := tb.db.GetContext(tb.ctx, &n, "SELECT COUNT(*) FROM webhook_queue"); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestEnqueueEventDoesNotWaitForSlowEndpoint(t *testing.T) {
	tb := newQueuedTestBackend(t)

	oldClient := secureHTTPClient
	secureHTTPClient = &http.Client{Timeout: 5 * time.Second}
	t.Cleanup(func() { secureHTTPClient = oldClient })

	const events = 4
	start := time.Now()
	for i := 0; i < events; i++ {
		if err := EnqueueEvent(tb.ctx, queuedTestEvent{RepoID: tb.repoID, EventType: EventPush, Seq: i}); err != nil {
			t.Fatal(err)
		}
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("enqueueing %d events took %s, want it to be independent of endpoint latency", events, elapsed)
	}

	if got, want := tb.queueLen(t), events*2; got != want {
		t.Fatalf("queued deliveries = %d, want %d", got, want)
	}

	d := NewDispatcher(tb.ctx)
	d.DispatchOnce(tb.ctx)

	if got := tb.queueLen(t); got != 0 {
		t.Fatalf("queue still has %d deliveries after dispatch", got)
	}

	slow, err := tb.store.ListWebhookDeliveriesByWebhookID(tb.ctx, tb.db, tb.slowID)
	if err != nil {
		t.Fatal(err)
	}
	fast, err := tb.store.ListWebhookDeliveriesByWebhookID(tb.ctx, tb.db, tb.fastID)
	if err != nil {
		t.Fatal(err)
	}
	if len(slow) != events || len(fast) != events {
		t.Fatalf("deliveries slow=%d fast=%d, want %d each", len(slow), len(fast), events)
	}

	tb.mu.Lock()
	defer tb.mu.Unlock()
	want := []int{0, 1, 2, 3}
	if len(tb.slowSeq) != events || len(tb.fastSeq) != events {
		t.Fatalf("received slow=%v fast=%v, want %v each", tb.slowSeq, tb.fastSeq, want)
	}
	for i := range want {
		if tb.slowSeq[i] != want[i] || tb.fastSeq[i] != want[i] {
			t.Fatalf("received slow=%v fast=%v, want %v each", tb.slowSeq, tb.fastSeq, want)
		}
	}
}

func TestQueuedEventRetriesAndSurvivesDispatcherRestart(t *testing.T) {
	tb := newQueuedTestBackend(t)

	oldClient := secureHTTPClient
	secureHTTPClient = &http.Client{Timeout: 2 * time.Second}
	t.Cleanup(func() { secureHTTPClient = oldClient })

	var fail atomic.Bool
	fail.Store(true)
	var mu sync.Mutex
	var order []int
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			http.Error(w, "try again", http.StatusServiceUnavailable)
			return
		}
		var body struct {
			Seq int `json:"seq"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		order = append(order, body.Seq)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(endpoint.Close)

	var hookID int64
	err := tb.db.TransactionContext(tb.ctx, func(tx *db.Tx) error {
		var err error
		hookID, err = tb.store.CreateWebhook(tb.ctx, tx, tb.repoID, endpoint.URL, "", int(ContentTypeJSON), true)
		if err != nil {
			return err
		}
		return tb.store.CreateWebhookEvents(tb.ctx, tx, hookID, []int{int(EventPush)})
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := EnqueueEvent(tb.ctx, queuedTestEvent{RepoID: tb.repoID, EventType: EventPush, Seq: 7}); err != nil {
		t.Fatal(err)
	}

	oldBase := queueRetryBase
	queueRetryBase = time.Millisecond
	t.Cleanup(func() { queueRetryBase = oldBase })

	NewDispatcher(tb.ctx).DispatchOnce(tb.ctx)
	if got := tb.queueLen(t); got == 0 {
		t.Fatal("failed delivery was dropped from the queue")
	}

	fail.Store(false)

	if _, err := tb.db.ExecContext(tb.ctx, tb.db.Rebind("UPDATE webhook_queue SET next_attempt_at = ?"), time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}

	// A new dispatcher represents a process restart: the queued event is
	// still there and is delivered without re-enqueueing it.
	NewDispatcher(tb.ctx).DispatchOnce(tb.ctx)
	if got := tb.queueLen(t); got != 0 {
		t.Fatalf("queue still has %d deliveries after retry", got)
	}

	deliveries, err := tb.store.ListWebhookDeliveriesByWebhookID(tb.ctx, tb.db, hookID)
	if err != nil {
		t.Fatal(err)
	}
	if len(deliveries) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(deliveries))
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 1 || order[0] != 7 {
		t.Fatalf("delivered order = %v, want [7]", order)
	}
}
