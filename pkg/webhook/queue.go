package webhook

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"charm.land/log/v2"
	"github.com/charmbracelet/soft-serve/pkg/db"
	"github.com/charmbracelet/soft-serve/pkg/db/models"
	"github.com/charmbracelet/soft-serve/pkg/store"
)

const (
	queuePollInterval = 250 * time.Millisecond
	queueLaneLimit    = 128
	queueLaneWorkers  = 8
)

var (
	queueRetryBase = time.Second
	queueRetryMax  = 5 * time.Minute
)

// EnqueueEvent persists one delivery per matching webhook without making any
// outbound requests. It is safe to call from a short-lived git hook process:
// once it returns, the event survives a restart and is delivered by the
// resident dispatcher.
func EnqueueEvent(ctx context.Context, payload EventPayload) error {
	dbx := db.FromContext(ctx)
	datastore := store.FromContext(ctx)
	if dbx == nil || datastore == nil {
		return errors.New("webhook queue requires a database")
	}

	event := payload.Event()
	now := time.Now().UnixMilli()
	return db.WrapError(dbx.TransactionContext(ctx, func(tx *db.Tx) error {
		webhooks, err := datastore.GetWebhooksByRepoIDWhereEvent(ctx, tx, payload.RepositoryID(), []int{int(event)})
		if err != nil {
			return err
		}

		for _, w := range webhooks {
			prepared, err := prepareRequest(w, event, payload)
			if err != nil {
				return err
			}

			headers, err := json.Marshal(prepared.Headers)
			if err != nil {
				return err
			}

			if err := datastore.CreateWebhookQueue(ctx, tx, models.WebhookQueue{
				DeliveryID:     prepared.ID,
				RepoID:         payload.RepositoryID(),
				WebhookID:      w.ID,
				Event:          int(event),
				RequestURL:     w.URL,
				RequestMethod:  http.MethodPost,
				RequestHeaders: string(headers),
				RequestBody:    prepared.Body,
				NextAttemptAt:  now,
			}); err != nil {
				return err
			}
		}

		return nil
	}))
}

// Dispatcher delivers queued webhook events from the resident backend.
// Deliveries are ordered per repository and webhook: a failed delivery is
// retried with backoff before later events in the same lane are attempted.
type Dispatcher struct {
	logger *log.Logger
	wake   chan struct{}
	mu     sync.Mutex
	active map[queueLane]struct{}
	dbMu   sync.Mutex
	wg     sync.WaitGroup
}

// NewDispatcher returns a webhook queue dispatcher.
func NewDispatcher(ctx context.Context) *Dispatcher {
	return &Dispatcher{
		logger: log.FromContext(ctx).WithPrefix("webhook"),
		wake:   make(chan struct{}, 1),
		active: make(map[queueLane]struct{}),
	}
}

// Wake asks the dispatcher to scan the queue immediately.
func (d *Dispatcher) Wake() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// Run drains the queue until ctx is canceled.
func (d *Dispatcher) Run(ctx context.Context) {
	ticker := time.NewTicker(queuePollInterval)
	defer ticker.Stop()

	for {
		d.dispatch(ctx)

		select {
		case <-ctx.Done():
			d.wg.Wait()
			return
		case <-ticker.C:
		case <-d.wake:
		}
	}
}

// DispatchOnce attempts every due lane once. It is exported so tests and
// alternate hosts can drive the queue without starting the polling loop.
func (d *Dispatcher) DispatchOnce(ctx context.Context) {
	d.dispatch(ctx)
	d.wg.Wait()
}

type queueLane struct {
	repoID    int64
	webhookID int64
}

func (d *Dispatcher) dispatch(ctx context.Context) {
	dbx := db.FromContext(ctx)
	datastore := store.FromContext(ctx)
	if dbx == nil || datastore == nil {
		return
	}

	d.dbMu.Lock()
	lanes, err := datastore.ListDueWebhookQueueLanes(ctx, dbx, time.Now().UnixMilli(), queueLaneLimit)
	d.dbMu.Unlock()
	if err != nil {
		d.logger.Error("error listing webhook queue", "err", err)
		return
	}

	sem := make(chan struct{}, queueLaneWorkers)
	for _, lane := range lanes {
		lane := lane
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}

		key := queueLane{repoID: lane.RepoID, webhookID: lane.WebhookID}
		d.mu.Lock()
		_, running := d.active[key]
		if !running {
			d.active[key] = struct{}{}
			d.wg.Add(1)
		}
		d.mu.Unlock()

		if running {
			<-sem
			continue
		}

		go func() {
			defer d.wg.Done()
			defer func() { <-sem }()
			defer func() {
				d.mu.Lock()
				delete(d.active, key)
				d.mu.Unlock()
			}()
			d.drainLane(ctx, lane)
		}()
	}
}

func (d *Dispatcher) drainLane(ctx context.Context, lane models.WebhookQueueLane) {
	dbx := db.FromContext(ctx)
	datastore := store.FromContext(ctx)
	logger := d.logger.With("repo_id", lane.RepoID, "webhook_id", lane.WebhookID)

	for {
		d.dbMu.Lock()
		item, err := datastore.GetWebhookQueueHead(ctx, dbx, lane.RepoID, lane.WebhookID)
		d.dbMu.Unlock()
		if errors.Is(err, sql.ErrNoRows) {
			return
		}
		if err != nil {
			logger.Error("error reading webhook queue", "err", err)
			return
		}

		if item.NextAttemptAt > time.Now().UnixMilli() {
			return
		}

		result, deliverErr := deliverQueued(ctx, item)
		if deliverErr != nil {
			if ctx.Err() != nil {
				return
			}

			attempts := item.Attempts + 1
			next := time.Now().Add(queueRetryDelay(attempts)).UnixMilli()
			d.dbMu.Lock()
			err := datastore.RetryWebhookQueue(ctx, dbx, item.ID, attempts, next, deliverErr.Error())
			d.dbMu.Unlock()
			if err != nil {
				logger.Error("error scheduling webhook retry", "delivery_id", item.DeliveryID, "err", err)
			}
			logger.Error("webhook delivery failed, will retry", "delivery_id", item.DeliveryID, "attempts", attempts, "err", deliverErr)
			return
		}

		d.dbMu.Lock()
		err = completeQueued(ctx, item, result)
		d.dbMu.Unlock()
		if err != nil {
			logger.Error("error completing webhook delivery", "delivery_id", item.DeliveryID, "err", err)
			return
		}
	}
}

func queueRetryDelay(attempts int) time.Duration {
	delay := queueRetryBase
	for i := 1; i < attempts && delay < queueRetryMax; i++ {
		delay *= 2
	}
	if delay > queueRetryMax {
		return queueRetryMax
	}
	return delay
}

type queuedResult struct {
	RequestError    error
	RequestHeaders  string
	ResponseStatus  int
	ResponseHeaders string
	ResponseBody    string
}

func deliverQueued(ctx context.Context, item models.WebhookQueue) (queuedResult, error) {
	var result queuedResult

	headers := http.Header{}
	if err := json.Unmarshal([]byte(item.RequestHeaders), &headers); err != nil {
		return result, fmt.Errorf("invalid queued request headers: %w", err)
	}
	for k, v := range headers {
		result.RequestHeaders += k + ": " + strings.Join(v, ", ") + "\n"
	}

	res, reqErr := do(ctx, item.RequestURL, item.RequestMethod, headers, strings.NewReader(item.RequestBody))
	result.RequestError = reqErr
	if res != nil {
		result.ResponseStatus = res.StatusCode
		for k, v := range res.Header {
			result.ResponseHeaders += k + ": " + strings.Join(v, ", ") + "\n"
		}
		if res.Body != nil {
			defer res.Body.Close() //nolint: errcheck
			body, err := io.ReadAll(res.Body)
			if err != nil {
				return result, err
			}
			result.ResponseBody = string(body)
		}
	}

	if reqErr != nil {
		return result, reqErr
	}
	if result.ResponseStatus < http.StatusOK || result.ResponseStatus >= http.StatusMultipleChoices {
		return result, fmt.Errorf("webhook returned HTTP %d", result.ResponseStatus)
	}

	return result, nil
}

func completeQueued(ctx context.Context, item models.WebhookQueue, result queuedResult) error {
	dbx := db.FromContext(ctx)
	datastore := store.FromContext(ctx)

	return db.WrapError(dbx.TransactionContext(ctx, func(tx *db.Tx) error {
		if err := datastore.CreateWebhookDelivery(
			ctx,
			tx,
			item.DeliveryID,
			item.WebhookID,
			item.Event,
			item.RequestURL,
			item.RequestMethod,
			result.RequestError,
			result.RequestHeaders,
			item.RequestBody,
			result.ResponseStatus,
			result.ResponseHeaders,
			result.ResponseBody,
		); err != nil {
			return err
		}

		return datastore.DeleteWebhookQueue(ctx, tx, item.ID)
	}))
}
