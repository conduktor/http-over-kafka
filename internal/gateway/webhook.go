package gateway

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

const (
	CallbackURLHeader   = "X-Callback-Url"
	signDomainCallback  = "http-over-kafka/callback/v1"
	callbackMaxAttempts = 3
	callbackHTTPTimeout = 5 * time.Second
)

var (
	gwWebhookRequestsTotal = telemetry.RegisterCounter(
		"hok_gateway_webhook_requests_total",
		"Inbound x-conduktor-webhook requests by service, provider, and verification result.",
	)
	gwCallbacksTotal = telemetry.RegisterCounter(
		"hok_gateway_callbacks_total",
		"Outbound ModeAsync completion webhook callback deliveries by service and result.",
	)
)

// AsyncCallbackPayload is the signed JSON body POSTed to an async completion callback URL.
type AsyncCallbackPayload struct {
	RequestID   string       `json:"requestId"`
	Status      string       `json:"status"`
	Service     string       `json:"service"`
	OperationID string       `json:"operationId"`
	HTTPStatus  int          `json:"httpStatus"`
	Outcome     wire.Outcome `json:"outcome"`
	Fault       wire.Fault   `json:"fault,omitempty"`
	CompletedAt string       `json:"completedAt"`
}

func (g *Gateway) authenticateWebhook(
	w http.ResponseWriter,
	r *http.Request,
	requestID, svcName string,
	wh *apispec.WebhookConfig,
	now time.Time,
) (wire.Caller, bool) {
	secrets := g.cfg.WebhookSecrets[wh.SecretRef]
	if len(secrets) == 0 {
		gwWebhookRequestsTotal.Inc(telemetry.Labels{"service": svcName, "provider": wh.Provider, "result": "unconfigured"})
		g.log.Error("webhook secretRef is not configured in HOK_WEBHOOK_SECRETS",
			"service", svcName, "secretRef", wh.SecretRef)
		writeProblem(w, requestID, http.StatusServiceUnavailable, ProblemTransportUnavailable,
			"Webhook secret unavailable", "webhook verification secret is not configured")
		return wire.Caller{}, false
	}

	rawBody, err := readBoundedBody(http.MaxBytesReader(w, r.Body, wire.MaxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeProblem(w, requestID, http.StatusRequestEntityTooLarge, ProblemPayloadTooLarge, "Payload too large",
				fmt.Sprintf("request bodies are limited to %d bytes", wire.MaxBodyBytes))
			return wire.Caller{}, false
		}
		writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest, "Invalid request", "request body could not be read")
		return wire.Caller{}, false
	}
	// Restore r.Body so downstream command construction reads the exact verified bytes.
	r.Body = io.NopCloser(bytes.NewReader(rawBody))
	r.ContentLength = int64(len(rawBody))

	if err := verifyWebhookHMAC(r.Header, rawBody, wh, secrets, now); err != nil {
		gwWebhookRequestsTotal.Inc(telemetry.Labels{"service": svcName, "provider": wh.Provider, "result": "rejected"})
		writeProblem(w, requestID, http.StatusUnauthorized, ProblemUnauthorized,
			"Webhook signature verification failed", err.Error())
		return wire.Caller{}, false
	}

	// Strip webhook signature header before forwarding/recording in Kafka.
	r.Header.Del(wh.SignatureHeader)

	// Automatically extract delivery ID into Idempotency-Key when absent so
	// provider webhook retries deduplicate seamlessly through Kafka!
	if strings.TrimSpace(r.Header.Get(wire.IdempotencyKeyHeader)) == "" {
		var extracted string
		if wh.IdempotencyKeyHeader != "" {
			extracted = strings.TrimSpace(r.Header.Get(wh.IdempotencyKeyHeader))
		}
		if extracted == "" && wh.IdempotencyKeyField != "" && len(rawBody) > 0 {
			extracted = extractJSONPathString(rawBody, wh.IdempotencyKeyField)
		}
		if extracted != "" && wire.ValidateIdempotencyKey(extracted) == nil {
			r.Header.Set(wire.IdempotencyKeyHeader, extracted)
		}
	}

	gwWebhookRequestsTotal.Inc(telemetry.Labels{"service": svcName, "provider": wh.Provider, "result": "accepted"})
	return wire.Caller{
		Application: wh.Caller,
		Instance:    wh.Provider,
	}, true
}

func verifyWebhookHMAC(hdr http.Header, body []byte, wh *apispec.WebhookConfig, secrets []string, now time.Time) error {
	sigHdr := strings.TrimSpace(hdr.Get(wh.SignatureHeader))
	if sigHdr == "" {
		return fmt.Errorf("missing %s header", wh.SignatureHeader)
	}

	switch wh.Provider {
	case apispec.WebhookProviderStripe:
		return verifyStripeSignature(sigHdr, body, secrets, wh.MaxSkew, now)
	case apispec.WebhookProviderGitHub:
		hexSig, ok := strings.CutPrefix(sigHdr, "sha256=")
		if !ok {
			return errors.New("X-Hub-Signature-256 must start with sha256=")
		}
		got, err := hex.DecodeString(strings.TrimSpace(hexSig))
		if err != nil {
			return errors.New("malformed hex signature")
		}
		if !matchHMACSHA256(body, got, secrets) {
			return errors.New("HMAC-SHA256 signature mismatch")
		}
		return nil
	case apispec.WebhookProviderShopify:
		got, err := base64.StdEncoding.DecodeString(sigHdr)
		if err != nil {
			return errors.New("malformed base64 HMAC signature")
		}
		if !matchHMACSHA256(body, got, secrets) {
			return errors.New("HMAC-SHA256 signature mismatch")
		}
		return nil
	case apispec.WebhookProviderSlack:
		tsStr := strings.TrimSpace(hdr.Get(wh.TimestampHeader))
		if err := verifyUnixTimestamp(tsStr, wh.MaxSkew, now); err != nil {
			return err
		}
		hexSig, ok := strings.CutPrefix(sigHdr, "v0=")
		if !ok {
			return errors.New("X-Slack-Signature must start with v0=")
		}
		got, err := hex.DecodeString(strings.TrimSpace(hexSig))
		if err != nil {
			return errors.New("malformed hex signature")
		}
		signed := make([]byte, 0, 4+len(tsStr)+len(body))
		signed = append(signed, "v0:"...)
		signed = append(signed, tsStr...)
		signed = append(signed, ':')
		signed = append(signed, body...)
		if !matchHMACSHA256(signed, got, secrets) {
			return errors.New("slack v0 HMAC-SHA256 signature mismatch")
		}
		return nil
	default: // hmac-sha256
		signed := body
		if wh.TimestampHeader != "" {
			tsStr := strings.TrimSpace(hdr.Get(wh.TimestampHeader))
			if err := verifyUnixTimestamp(tsStr, wh.MaxSkew, now); err != nil {
				return err
			}
			signed = make([]byte, 0, len(tsStr)+1+len(body))
			signed = append(signed, tsStr...)
			signed = append(signed, '.')
			signed = append(signed, body...)
		}
		cand := strings.TrimPrefix(sigHdr, "sha256=")
		if got, err := hex.DecodeString(cand); err == nil && len(got) == sha256.Size {
			if matchHMACSHA256(signed, got, secrets) {
				return nil
			}
			return errors.New("HMAC-SHA256 signature mismatch")
		}
		if got, err := base64.StdEncoding.DecodeString(cand); err == nil && len(got) == sha256.Size {
			if matchHMACSHA256(signed, got, secrets) {
				return nil
			}
			return errors.New("HMAC-SHA256 signature mismatch")
		}
		return errors.New("malformed HMAC-SHA256 signature")
	}
}

func verifyStripeSignature(sigHdr string, body []byte, secrets []string, maxSkew time.Duration, now time.Time) error {
	var tsStr string
	var v1Sigs [][]byte
	for part := range strings.SplitSeq(sigHdr, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		switch strings.TrimSpace(k) {
		case "t":
			tsStr = strings.TrimSpace(v)
		case "v1":
			if decoded, err := hex.DecodeString(strings.TrimSpace(v)); err == nil && len(decoded) == sha256.Size {
				v1Sigs = append(v1Sigs, decoded)
			}
		}
	}
	if tsStr == "" || len(v1Sigs) == 0 {
		return errors.New("malformed Stripe-Signature header (want t=<ts>,v1=<hex>)")
	}
	if err := verifyUnixTimestamp(tsStr, maxSkew, now); err != nil {
		return err
	}
	signed := make([]byte, 0, len(tsStr)+1+len(body))
	signed = append(signed, tsStr...)
	signed = append(signed, '.')
	signed = append(signed, body...)

	for _, sig := range v1Sigs {
		if matchHMACSHA256(signed, sig, secrets) {
			return nil
		}
	}
	return errors.New("stripe v1 HMAC-SHA256 signature mismatch")
}

func verifyUnixTimestamp(tsStr string, maxSkew time.Duration, now time.Time) error {
	if tsStr == "" {
		return errors.New("missing webhook timestamp")
	}
	sec, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return errors.New("invalid webhook unix timestamp")
	}
	if maxSkew <= 0 {
		maxSkew = 5 * time.Minute
	}
	ts := time.Unix(sec, 0)
	diff := now.Sub(ts)
	if diff < 0 {
		diff = -diff
	}
	if diff > maxSkew {
		return fmt.Errorf("webhook timestamp outside %s replay window", maxSkew)
	}
	return nil
}

func matchHMACSHA256(payload, candidate []byte, secrets []string) bool {
	matched := false
	for _, sec := range secrets {
		mac := hmac.New(sha256.New, []byte(sec))
		_, _ = mac.Write(payload)
		expected := mac.Sum(nil)
		if hmac.Equal(expected, candidate) {
			matched = true
		}
	}
	return matched
}

func extractJSONPathString(raw []byte, expr string) string {
	trimmed := strings.TrimPrefix(expr, "$.")
	if trimmed == "" {
		return ""
	}
	var root any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if dec.Decode(&root) != nil {
		return ""
	}
	cur := root
	for step := range strings.SplitSeq(trimmed, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return ""
		}
		cur, ok = m[step]
		if !ok {
			return ""
		}
	}
	switch v := cur.(type) {
	case string:
		return strings.TrimSpace(v)
	case json.Number:
		return v.String()
	default:
		return ""
	}
}

func (g *Gateway) resolveAsyncCallback(
	w http.ResponseWriter,
	r *http.Request,
	requestID string,
	op *apispec.Operation,
) (callbackURL, secretRef string, ok bool) {
	hdrVals := r.Header.Values(CallbackURLHeader)
	r.Header.Del(CallbackURLHeader)
	if len(hdrVals) > 1 {
		writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest,
			"Invalid request", "multiple X-Callback-Url headers")
		return "", "", false
	}
	if op.Callback != nil {
		secretRef = op.Callback.SecretRef
	}
	if len(hdrVals) == 1 && strings.TrimSpace(hdrVals[0]) != "" {
		rawURL := strings.TrimSpace(hdrVals[0])
		u, err := url.Parse(rawURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			writeProblem(w, requestID, http.StatusBadRequest, ProblemInvalidRequest,
				"Invalid callback URL", "X-Callback-Url must be a valid http(s) URL")
			return "", "", false
		}
		if !g.isCallbackHostAllowed(u.Host) {
			writeProblem(w, requestID, http.StatusForbidden, ProblemPolicyDenied,
				"Callback host not allowed",
				fmt.Sprintf("callback host %q is not permitted by HOK_CALLBACK_ALLOWLIST", u.Host))
			return "", "", false
		}
		return rawURL, secretRef, true
	}
	if op.Callback != nil && op.Callback.URL != "" {
		return op.Callback.URL, secretRef, true
	}
	return "", "", true
}

func (g *Gateway) isCallbackHostAllowed(targetHost string) bool {
	if len(g.cfg.CallbackAllowlist) == 0 {
		return false
	}
	targetLower := strings.ToLower(strings.TrimSpace(targetHost))
	targetHostname := targetLower
	if h, _, err := net.SplitHostPort(targetLower); err == nil {
		targetHostname = h
	}
	for _, pat := range g.cfg.CallbackAllowlist {
		p := strings.ToLower(strings.TrimSpace(pat))
		if p == "" {
			continue
		}
		if p == "*" || p == targetLower || p == targetHostname {
			return true
		}
		if suffix, ok := strings.CutPrefix(p, "*."); ok {
			if strings.HasSuffix(targetHostname, "."+suffix) {
				return true
			}
		}
	}
	return false
}

func (g *Gateway) enqueueAsyncCallback(entry asyncEntry, completedAt time.Time) {
	if entry.callbackURL == "" {
		return
	}
	select {
	case g.callbackSem <- struct{}{}:
	default:
		// Pool full: drop non-blockingly and count failure so reply loop never stalls.
		gwCallbacksTotal.Inc(telemetry.Labels{"service": entry.status.Service, "result": "failed"})
		g.log.Warn("async callback worker pool full; callback skipped",
			"requestId", entry.status.RequestID, "url", entry.callbackURL)
		return
	}

	g.callbackWG.Add(1)
	go func() {
		defer g.callbackWG.Done()
		defer func() { <-g.callbackSem }()
		g.deliverAsyncCallback(entry, completedAt)
	}()
}

func (g *Gateway) deliverAsyncCallback(entry asyncEntry, completedAt time.Time) {
	payload := AsyncCallbackPayload{
		RequestID:   entry.status.RequestID,
		Status:      "completed",
		Service:     entry.status.Service,
		OperationID: entry.status.OperationID,
		HTTPStatus:  entry.status.HTTPStatus,
		Outcome:     entry.status.Outcome,
		Fault:       entry.status.Fault,
		CompletedAt: completedAt.UTC().Format(time.RFC3339Nano),
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	sig := g.cfg.Signer.Sign(signDomainCallback, body)
	edSigB64 := base64.StdEncoding.EncodeToString(sig)

	var hmacHex string
	if entry.callbackSecretRef != "" {
		if secs := g.cfg.WebhookSecrets[entry.callbackSecretRef]; len(secs) > 0 {
			mac := hmac.New(sha256.New, []byte(secs[0]))
			_, _ = mac.Write(body)
			hmacHex = hex.EncodeToString(mac.Sum(nil))
		}
	}

	client := g.callbackClient
	if client == nil {
		client = &http.Client{Timeout: callbackHTTPTimeout}
	}

	for try := 1; try <= callbackMaxAttempts; try++ {
		ctx, cancel := context.WithTimeout(context.Background(), callbackHTTPTimeout)
		req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, entry.callbackURL, bytes.NewReader(body))
		if rerr != nil {
			cancel()
			break
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(wire.RequestIDHeader, entry.status.RequestID)
		req.Header.Set("X-Hok-Key-Id", g.cfg.Signer.KeyID())
		req.Header.Set("X-Hok-Signature", "ed25519="+edSigB64)
		if hmacHex != "" {
			req.Header.Set("X-Hok-Signature-256", "sha256="+hmacHex)
		}

		resp, derr := client.Do(req)
		if derr == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
		}
		cancel()

		if derr == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			gwCallbacksTotal.Inc(telemetry.Labels{"service": entry.status.Service, "result": "delivered"})
			return
		}
		if try < callbackMaxAttempts {
			time.Sleep(time.Duration(try*50) * time.Millisecond)
		}
	}

	gwCallbacksTotal.Inc(telemetry.Labels{"service": entry.status.Service, "result": "failed"})
	g.log.Warn("async completion callback delivery failed after retries",
		"requestId", entry.status.RequestID, "service", entry.status.Service, "url", entry.callbackURL)
}
