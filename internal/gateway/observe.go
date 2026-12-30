package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultObserveQueueSize     = 4096
	defaultObserveMaxQueueBytes = 64 << 20 // 64 MiB deterministic memory bound
)

type queuedObserved struct {
	rec      *kgo.Record
	fallback func() (*kgo.Record, bool)
	bytes    int64
}

func recordApproxBytes(rec *kgo.Record) int64 {
	n := int64(len(rec.Topic) + len(rec.Key) + len(rec.Value) + 128)
	for _, h := range rec.Headers {
		n += int64(len(h.Key) + len(h.Value))
	}
	return n
}

// observeEmptyBody prevents net/http's Transport from treating an empty-body
// mutation carrying Idempotency-Key as replayable on a broken idle connection.
type observeEmptyBody struct{}

func (observeEmptyBody) Read([]byte) (int, error) { return 0, io.EOF }
func (observeEmptyBody) Close() error             { return nil }

// observe executes a ModeObserve mutation by proxying directly to svc.Upstream
// over HTTP (never waiting on Kafka) and asynchronously emitting a signed
// TypeObservedResult record to http.results.<service> on a best-effort basis.
func (g *Gateway) observe(w http.ResponseWriter, r *http.Request, requestID string, svc *service, match apispec.Match, caller wire.Caller) {
	start := time.Now().UTC()
	upstream := svc.Upstream
	unescapedPath, rawPath, err := joinUpstreamPath(upstream, r.URL)
	if err != nil {
		writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request", "invalid URL path escaping")
		return
	}

	ctx, cancel := context.WithTimeoutCause(r.Context(), g.cfg.Timeout, errPassthroughTimeout)
	defer cancel()

	reqPrefix, err := readBoundedBody(io.LimitReader(r.Body, wire.MaxBodyBytes+1))
	if err != nil {
		g.log.Info("request body read failed", "requestId", requestID, "operation", match.Operation.ID, "err", err)
		writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request", "request body could not be read")
		return
	}
	reqTooLarge := len(reqPrefix) > wire.MaxBodyBytes

	st := svc.current()
	rawQuery := st.Secrets.rawQuery(r.URL.RawQuery)
	filteredHeaders := st.Secrets.requestHeaders(r.Header)
	h := filteredHeaders.HTTP()
	alt, _ := svc.Credentials.Alternative(match.Operation) // satisfiable: checked in New
	outQuery := svc.Credentials.Inject(st.Spec, alt, h, rawQuery)

	h.Del(wire.CallerDelegatedByHeader)
	h.Del(wire.CallerAgentSessionHeader)
	h.Set(wire.CallerApplicationHeader, caller.Application)
	h.Set(wire.CallerInstanceHeader, caller.Instance)
	if caller.DelegatedBy != "" {
		h.Set(wire.CallerDelegatedByHeader, caller.DelegatedBy)
	}
	if caller.AgentSession != "" {
		h.Set(wire.CallerAgentSessionHeader, caller.AgentSession)
	}
	h.Set(wire.RequestIDHeader, requestID)
	if tp := r.Header.Get("traceparent"); tp != "" {
		h.Set("Traceparent", tp)
	}
	if h.Get("User-Agent") == "" {
		h["User-Agent"] = nil
	}

	outURL := &url.URL{
		Scheme:   upstream.Scheme,
		Host:     upstream.Host,
		Path:     unescapedPath,
		RawPath:  rawPath,
		RawQuery: outQuery,
	}
	outReq, err := http.NewRequestWithContext(ctx, r.Method, upstream.Scheme+"://"+upstream.Host, nil)
	if err != nil {
		g.log.Warn("observe build request failed", "requestId", requestID, "err", err)
		writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemUpstreamUnavailable,
			"Service unavailable", "the service could not be reached")
		return
	}
	outReq.URL = outURL
	outReq.Host = upstream.Host
	outReq.Header = h
	switch {
	case reqTooLarge:
		outReq.Body = io.NopCloser(io.MultiReader(bytes.NewReader(reqPrefix), r.Body))
		outReq.ContentLength = r.ContentLength
	case len(reqPrefix) > 0:
		outReq.Body = io.NopCloser(bytes.NewReader(reqPrefix))
		outReq.ContentLength = int64(len(reqPrefix))
	default:
		outReq.Body = observeEmptyBody{}
		outReq.ContentLength = 0
	}
	outReq.GetBody = nil

	resp, err := g.observeClient.Do(outReq) //nolint:gosec // G704: upstream host/scheme are pinned to operator-configured Service.Upstream
	if err != nil {
		switch {
		case errors.Is(context.Cause(ctx), errPassthroughTimeout):
			writeProblem(w, requestID, http.StatusGatewayTimeout, wire.ProblemTypeTimeout,
				"Gateway timeout", "no response from the service within "+g.cfg.Timeout.String())
		case r.Context().Err() != nil:
			// Caller left; nobody to answer.
		default:
			g.log.Warn("observe upstream failed", "requestId", requestID, "err", err)
			writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemUpstreamUnavailable,
				"Service unavailable", "the service could not be reached")
		}
		return
	}
	defer resp.Body.Close()

	respPrefix, respReadErr := readBoundedBody(io.LimitReader(resp.Body, wire.MaxBodyBytes+1))
	completedAt := time.Now().UTC()
	respTooLarge := len(respPrefix) > wire.MaxBodyBytes

	respHeaders := wire.ResponseHeaders(resp.Header)
	var (
		wireResp wire.Response
		copyErr  error
	)
	if !respTooLarge && respReadErr != nil {
		wireResp = wire.FaultResponse(requestID, wire.FaultResponseIncomplete, respReadErr.Error())
		wireResp.UpstreamStatus = resp.StatusCode
		writeResponse(w, requestID, wireResp)
	} else {
		wh := w.Header()
		for name, values := range respHeaders.HTTP() {
			wh[name] = values
		}
		wh.Set(wire.RequestIDHeader, requestID)
		if !respTooLarge && bodyAllowed(resp.StatusCode) {
			wh.Set("Content-Length", strconv.Itoa(len(respPrefix)))
		}
		w.WriteHeader(resp.StatusCode)
		if bodyAllowed(resp.StatusCode) {
			if len(respPrefix) > 0 {
				_, _ = w.Write(respPrefix)
			}
			if respTooLarge {
				_, copyErr = io.Copy(w, resp.Body)
			}
		}
		switch {
		case copyErr != nil:
			wireResp = wire.FaultResponse(requestID, wire.FaultResponseIncomplete, copyErr.Error())
			wireResp.UpstreamStatus = resp.StatusCode
		case respTooLarge && respReadErr != nil:
			wireResp = wire.FaultResponse(requestID, wire.FaultResponseIncomplete, respReadErr.Error())
			wireResp.UpstreamStatus = resp.StatusCode
			copyErr = respReadErr
		case respTooLarge:
			wireResp = wire.FaultResponse(requestID, wire.FaultResponseTooLarge,
				fmt.Sprintf("body exceeds %d bytes", wire.MaxBodyBytes))
			wireResp.UpstreamStatus = resp.StatusCode
		default:
			wireResp = wire.Response{
				V:         wire.Version,
				RequestID: requestID,
				Status:    resp.StatusCode,
				Headers:   respHeaders,
				Body:      wire.NewBody(respPrefix),
			}
		}
	}

	g.recordObserved(r, requestID, svc, match, caller, start, completedAt, rawQuery, filteredHeaders, reqPrefix, reqTooLarge, wireResp)

	if copyErr != nil {
		panic(http.ErrAbortHandler)
	}
}

func (g *Gateway) recordObserved(
	r *http.Request,
	requestID string,
	svc *service,
	match apispec.Match,
	caller wire.Caller,
	start, completedAt time.Time,
	rawQuery string,
	filteredHeaders wire.Headers,
	reqPrefix []byte,
	reqTooLarge bool,
	wireResp wire.Response,
) {
	svcName := svc.current().Spec.Name()
	if reqTooLarge {
		g.dropObserved("observed request body exceeds max bytes, result dropped",
			"requestId", requestID, "service", svcName, "operation", match.Operation.ID)
		return
	}
	// Fast pre-check before marshaling JSON and computing an Ed25519 signature:
	// when Kafka is disconnected, drop immediately with zero cryptographic waste.
	if !g.KafkaConnected() {
		g.dropObserved("kafka not ready, dropping observed result",
			"requestId", requestID, "service", svcName, "operation", match.Operation.ID)
		return
	}

	var idemKey string
	if keys := r.Header.Values(wire.IdempotencyKeyHeader); len(keys) == 1 && keys[0] != "" {
		if wire.ValidateIdempotencyKey(keys[0]) == nil {
			idemKey = keys[0]
		}
	}
	cmd := wire.Command{
		V:              wire.Version,
		RequestID:      requestID,
		Service:        svcName,
		OperationID:    match.Operation.ID,
		Method:         r.Method,
		PathTemplate:   match.Operation.PathTemplate,
		Path:           r.URL.EscapedPath(),
		RawQuery:       rawQuery,
		PathParams:     match.PathParams,
		Caller:         caller,
		Headers:        filteredHeaders,
		Body:           wire.NewBody(reqPrefix),
		IdempotencyKey: idemKey,
		TraceParent:    r.Header.Get("traceparent"),
		ReplyTo:        wire.ReplyTopic(g.cfg.Instance),
		Deadline:       start.Add(g.cfg.Timeout),
		IssuedAt:       start,
		ExpiresAt:      start.Add(g.cfg.CommandTTL),
	}
	res, err := wire.NewResult(cmd, wireResp, completedAt)
	if err != nil {
		g.dropObserved("observed result invalid, dropped", "requestId", requestID, "err", err)
		return
	}
	rec, err := wire.EncodeObservedResult(res, g.cfg.Signer)
	if err != nil {
		g.dropObserved("observed result encode failed, dropped", "requestId", requestID, "err", err)
		return
	}
	fallback := func() (*kgo.Record, bool) {
		degResp := wireResp
		if degResp.Fault == "" {
			degResp = wire.FaultResponse(requestID, wire.FaultResponseTooLarge, "observed response omitted to fit broker max.message.bytes")
			degResp.UpstreamStatus = wireResp.Status
		}
		degRes, nerr := wire.NewResult(cmd, degResp, completedAt)
		if nerr != nil {
			return nil, false
		}
		degRec, eerr := wire.EncodeObservedResult(degRes, g.cfg.Signer)
		if eerr != nil {
			return nil, false
		}
		if len(degRec.Value) >= len(rec.Value) {
			degCmd := cmd
			degCmd.Body = wire.NewBody(nil)
			degRes2, nerr2 := wire.NewResult(degCmd, degResp, completedAt)
			if nerr2 != nil {
				return nil, false
			}
			degRec2, eerr2 := wire.EncodeObservedResult(degRes2, g.cfg.Signer)
			if eerr2 != nil {
				return nil, false
			}
			return degRec2, true
		}
		return degRec, true
	}
	g.enqueueObserved(rec, fallback, requestID, svcName, match.Operation.ID)
}

func (g *Gateway) enqueueObserved(rec *kgo.Record, fallback func() (*kgo.Record, bool), requestID, service, operation string) {
	recBytes := recordApproxBytes(rec)
	g.obsMu.Lock()
	if !g.obsAccepting || !g.KafkaConnected() {
		g.obsMu.Unlock()
		g.dropObserved("kafka not ready, dropping observed result",
			"requestId", requestID, "service", service, "operation", operation)
		return
	}
	if g.obsQueuedBytes.Load()+recBytes > g.obsMaxQueueBytes {
		g.obsMu.Unlock()
		g.dropObserved("observed result queue byte budget exceeded, dropping observed result",
			"requestId", requestID, "service", service, "operation", operation, "recordBytes", recBytes)
		return
	}
	select {
	case g.observedCh <- queuedObserved{rec: rec, fallback: fallback, bytes: recBytes}:
		g.obsQueuedBytes.Add(recBytes)
		g.obsMu.Unlock()
	default:
		g.obsMu.Unlock()
		g.dropObserved("observed result queue full, dropping observed result",
			"requestId", requestID, "service", service, "operation", operation)
	}
}

func (g *Gateway) dropObserved(msg string, args ...any) {
	g.observedDropped.Add(1)
	gwObservedDroppedTotal.Inc(telemetry.Labels{"instance": g.cfg.Instance})
	g.log.Warn(msg, args...)
}

func (g *Gateway) drainObserved(ctx context.Context, producer *kgo.Client, inFlight *sync.WaitGroup) {
	sem := make(chan struct{}, cap(g.observedCh))
	stopAndDrain := func() {
		g.obsMu.Lock()
		g.obsAccepting = false
		for {
			select {
			case item := <-g.observedCh:
				g.obsQueuedBytes.Add(-item.bytes)
				g.dropObserved("gateway stopping, dropping queued observed result", "topic", item.rec.Topic)
			default:
				g.obsMu.Unlock()
				return
			}
		}
	}
	for {
		select {
		case <-ctx.Done():
			stopAndDrain()
			return
		case item := <-g.observedCh:
			g.obsQueuedBytes.Add(-item.bytes)
			rec := item.rec
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				g.dropObserved("gateway stopping, dropping queued observed result", "topic", rec.Topic)
				stopAndDrain()
				return
			}
			inFlight.Add(1)
			fb := item.fallback
			producer.Produce(ctx, rec, func(r *kgo.Record, err error) {
				defer inFlight.Done()
				defer func() { <-sem }()
				if err == nil {
					return
				}
				if errors.Is(err, kerr.MessageTooLarge) && fb != nil {
					if degRec, ok := fb(); ok {
						if ferr := producer.ProduceSync(ctx, degRec).FirstErr(); ferr == nil {
							g.log.Warn("observed result degraded to fit broker max.message.bytes", "topic", r.Topic)
							return
						}
					}
				}
				g.dropObserved("observed result produce failed", "topic", r.Topic, "err", err)
			})
		}
	}
}
