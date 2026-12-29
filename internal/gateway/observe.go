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
	"strings"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/twmb/franz-go/pkg/kgo"
)

const defaultObserveQueueSize = 4096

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
	ctx, cancel := context.WithTimeoutCause(r.Context(), g.cfg.Timeout, errPassthroughTimeout)
	defer cancel()

	reqPrefix, err := io.ReadAll(io.LimitReader(r.Body, wire.MaxBodyBytes+1))
	if err != nil {
		g.log.Info("request body read failed", "requestId", requestID, "operation", match.Operation.ID, "err", err)
		writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request", "request body could not be read")
		return
	}
	reqTooLarge := len(reqPrefix) > wire.MaxBodyBytes

	upstream := svc.Upstream
	rawQuery := svc.secrets.rawQuery(r.URL.RawQuery)
	filteredHeaders := svc.secrets.requestHeaders(r.Header)
	h := filteredHeaders.HTTP()
	alt, _ := svc.Credentials.Alternative(match.Operation) // satisfiable: checked in New
	outQuery := svc.Credentials.Inject(svc.Spec, alt, h, rawQuery)

	h.Set(wire.CallerApplicationHeader, caller.Application)
	h.Set(wire.CallerInstanceHeader, caller.Instance)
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
		Path:     strings.TrimSuffix(upstream.Path, "/") + r.URL.Path,
		RawPath:  strings.TrimSuffix(upstream.EscapedPath(), "/") + r.URL.EscapedPath(),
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

	resp, err := g.observeClient.Do(outReq)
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

	respPrefix, respReadErr := io.ReadAll(io.LimitReader(resp.Body, wire.MaxBodyBytes+1))
	completedAt := time.Now().UTC()
	respTooLarge := len(respPrefix) > wire.MaxBodyBytes

	respHeaders := wire.ResponseHeaders(resp.Header)
	wh := w.Header()
	for name, values := range respHeaders.HTTP() {
		wh[name] = values
	}
	wh.Set(wire.RequestIDHeader, requestID)
	if !respTooLarge && respReadErr == nil && bodyAllowed(resp.StatusCode) {
		wh.Set("Content-Length", strconv.Itoa(len(respPrefix)))
	}
	w.WriteHeader(resp.StatusCode)
	if bodyAllowed(resp.StatusCode) {
		if len(respPrefix) > 0 {
			_, _ = w.Write(respPrefix)
		}
		if respTooLarge {
			_, _ = io.Copy(w, resp.Body)
		}
	}

	if reqTooLarge {
		g.dropObserved("observed request body exceeds max bytes, result dropped",
			"requestId", requestID, "service", svc.Spec.Name(), "operation", match.Operation.ID)
		return
	}
	if respReadErr != nil {
		g.dropObserved("observed response body incomplete, result dropped",
			"requestId", requestID, "service", svc.Spec.Name(), "operation", match.Operation.ID, "err", respReadErr)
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
		Service:        svc.Spec.Name(),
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
	var wireResp wire.Response
	if respTooLarge {
		wireResp = wire.FaultResponse(requestID, wire.FaultResponseTooLarge,
			fmt.Sprintf("body exceeds %d bytes", wire.MaxBodyBytes))
		wireResp.UpstreamStatus = resp.StatusCode
	} else {
		wireResp = wire.Response{
			V:         wire.Version,
			RequestID: requestID,
			Status:    resp.StatusCode,
			Headers:   respHeaders,
			Body:      wire.NewBody(respPrefix),
		}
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
	if !g.Ready() {
		g.dropObserved("kafka not ready, dropping observed result",
			"requestId", requestID, "service", svc.Spec.Name(), "operation", match.Operation.ID)
		return
	}
	select {
	case g.observedCh <- rec:
	default:
		g.dropObserved("observed result queue full, dropping observed result",
			"requestId", requestID, "service", svc.Spec.Name(), "operation", match.Operation.ID)
	}
}

func (g *Gateway) dropObserved(msg string, args ...any) {
	g.observedDropped.Add(1)
	gwObservedDroppedTotal.Inc(telemetry.Labels{"instance": g.cfg.Instance})
	g.log.Warn(msg, args...)
}

func (g *Gateway) drainObserved(ctx context.Context, producer *kgo.Client) {
	sem := make(chan struct{}, cap(g.observedCh))
	for {
		select {
		case <-ctx.Done():
			return
		case rec := <-g.observedCh:
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				g.dropObserved("gateway stopping, dropping queued observed result", "topic", rec.Topic)
				return
			}
			producer.Produce(ctx, rec, func(r *kgo.Record, err error) {
				<-sem
				if err != nil {
					g.dropObserved("observed result produce failed", "topic", r.Topic, "err", err)
				}
			})
		}
	}
}
