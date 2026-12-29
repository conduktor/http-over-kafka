package gateway

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

const (
	defaultAsyncCacheSize = 16384
	defaultAsyncCacheTTL  = time.Hour
	asyncRequestsPrefix   = "/_hok/requests/"
)

// AsyncStatus is the JSON body returned on 202 Accepted and by
// GET /_hok/requests/{requestId}.
type AsyncStatus struct {
	RequestID   string       `json:"requestId"`
	Status      string       `json:"status"` // "accepted" or "completed"
	Service     string       `json:"service"`
	OperationID string       `json:"operationId"`
	ExpiresAt   string       `json:"expiresAt,omitempty"`
	HTTPStatus  int          `json:"httpStatus,omitempty"`
	Outcome     wire.Outcome `json:"outcome,omitempty"`
	Fault       wire.Fault   `json:"fault,omitempty"`
}

type asyncEntry struct {
	callerApp string
	status    AsyncStatus
	evictAt   time.Time
}

type asyncCache struct {
	mu      sync.Mutex
	maxSize int
	ttl     time.Duration
	lru     *list.List // front = most recent; Value is *asyncItem
	byID    map[string]*list.Element
}

type asyncItem struct {
	id    string
	entry asyncEntry
}

func newAsyncCache(maxSize int, ttl time.Duration) *asyncCache {
	if maxSize <= 0 {
		maxSize = defaultAsyncCacheSize
	}
	if ttl <= 0 {
		ttl = defaultAsyncCacheTTL
	}
	return &asyncCache{
		maxSize: maxSize,
		ttl:     ttl,
		lru:     list.New(),
		byID:    make(map[string]*list.Element),
	}
}

func (c *asyncCache) recordAccepted(callerApp string, st AsyncStatus, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(now)
	if el, exists := c.byID[st.RequestID]; exists {
		it := el.Value.(*asyncItem)
		it.entry = asyncEntry{callerApp: callerApp, status: st, evictAt: now.Add(c.ttl)}
		c.lru.MoveToFront(el)
		return
	}
	if c.lru.Len() >= c.maxSize {
		back := c.lru.Back()
		if back != nil {
			c.removeElementLocked(back)
		}
	}
	el := c.lru.PushFront(&asyncItem{
		id:    st.RequestID,
		entry: asyncEntry{callerApp: callerApp, status: st, evictAt: now.Add(c.ttl)},
	})
	c.byID[st.RequestID] = el
}

func (c *asyncCache) delete(requestID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.byID[requestID]; ok {
		c.removeElementLocked(el)
	}
}

func (c *asyncCache) serviceOf(requestID string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.byID[requestID]
	if !ok {
		return "", false
	}
	return el.Value.(*asyncItem).entry.status.Service, true
}

func (c *asyncCache) complete(resp wire.Response, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.byID[resp.RequestID]
	if !ok {
		return false
	}
	it := el.Value.(*asyncItem)
	if now.After(it.entry.evictAt) {
		c.removeElementLocked(el)
		return false
	}
	it.entry.status.Status = "completed"
	it.entry.status.HTTPStatus = resp.Status
	it.entry.status.Outcome = wire.OutcomeOf(resp)
	it.entry.status.Fault = resp.Fault
	it.entry.evictAt = now.Add(c.ttl)
	c.lru.MoveToFront(el)
	return true
}

func (c *asyncCache) get(requestID string, now time.Time) (asyncEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.byID[requestID]
	if !ok {
		return asyncEntry{}, false
	}
	it := el.Value.(*asyncItem)
	if now.After(it.entry.evictAt) {
		c.removeElementLocked(el)
		return asyncEntry{}, false
	}
	c.lru.MoveToFront(el)
	return it.entry, true
}

func (c *asyncCache) pruneExpiredLocked(now time.Time) {
	for back := c.lru.Back(); back != nil; {
		prev := back.Prev()
		if now.After(back.Value.(*asyncItem).entry.evictAt) {
			c.removeElementLocked(back)
		}
		back = prev
	}
}

func (c *asyncCache) removeElementLocked(el *list.Element) {
	it := c.lru.Remove(el).(*asyncItem)
	delete(c.byID, it.id)
}

func (g *Gateway) mutateAsync(w http.ResponseWriter, r *http.Request, requestID string, svc *service, match apispec.Match, caller wire.Caller) {
	start := time.Now()
	log := g.log.With("requestId", requestID, "operation", match.Operation.ID)
	producer := g.producer.Load()
	if producer == nil {
		w.Header().Set("Retry-After", "1")
		writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemTransportUnavailable,
			"Transport unavailable: the operation was not applied", "gateway is not connected to Kafka yet")
		return
	}

	cmd, rec, ok := g.buildSignedCommand(w, r, requestID, svc, match, caller, start)
	if !ok {
		return
	}

	st := AsyncStatus{
		RequestID:   requestID,
		Status:      "accepted",
		Service:     svc.Spec.Name(),
		OperationID: match.Operation.ID,
		ExpiresAt:   cmd.ExpiresAt.UTC().Format(time.RFC3339),
	}
	// Record before ProduceSync so a fast bridge reply on the reply topic
	// cannot arrive before the status entry exists.
	g.asyncStatuses.recordAccepted(caller.Application, st, start)

	pctx, cancel := context.WithDeadline(r.Context(), cmd.Deadline)
	err := producer.ProduceSync(pctx, rec).FirstErr()
	cancel()
	if err != nil {
		g.asyncStatuses.delete(requestID)
		log.Warn("async command produce failed", "err", err)
		writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemTransportUnavailable,
			"Transport unavailable: the operation was not applied", "the command could not be published; it is safe to retry")
		return
	}

	body, err := json.Marshal(st)
	if err != nil {
		panic(err)
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	h.Set(wire.RequestIDHeader, requestID)
	h.Set("Location", asyncRequestsPrefix+requestID)
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write(body)
}

func (g *Gateway) serveAsyncStatus(w http.ResponseWriter, r *http.Request, requestID string) {
	caller, err := g.cfg.Auth.Authenticate(r)
	if err != nil {
		var ae *authError
		errors.As(err, &ae)
		w.Header().Set("WWW-Authenticate", ae.challenge())
		writeProblem(w, requestID, http.StatusUnauthorized, ProblemUnauthorized, "Unauthorized", ae.detail)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeProblem(w, requestID, http.StatusMethodNotAllowed, ProblemMethodNotAllowed, "Method not allowed",
			r.Method+" is not allowed on async request status")
		return
	}
	targetID, ok := strings.CutPrefix(r.URL.EscapedPath(), asyncRequestsPrefix)
	if !ok || targetID == "" || strings.Contains(targetID, "/") {
		writeProblem(w, requestID, http.StatusNotFound, ProblemNoOperation, "No such request", "async request not found")
		return
	}
	entry, found := g.asyncStatuses.get(targetID, time.Now())
	if !found || entry.callerApp != caller.Application {
		writeProblem(w, requestID, http.StatusNotFound, ProblemNoOperation, "No such request", "async request not found")
		return
	}
	body, err := json.Marshal(entry.status)
	if err != nil {
		panic(err)
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	h.Set(wire.RequestIDHeader, requestID)
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}
