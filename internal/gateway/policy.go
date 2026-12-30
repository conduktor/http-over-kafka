package gateway

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/telemetry"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

var (
	gwThrottledTotal = telemetry.RegisterCounter(
		"hok_gateway_throttled_total",
		"Requests rejected with HTTP 429 by caller rate limiting policy.",
	)
	gwPolicyDeniedTotal = telemetry.RegisterCounter(
		"hok_gateway_policy_denied_total",
		"Requests rejected by x-conduktor-policy guardrails (caller_forbidden, missing_idempotency_key).",
	)
)

const maxCallerRateBuckets = 16384

type callerBucket struct {
	tokens   float64
	lastTick time.Time
	rps      float64
	burst    float64
}

type callerRateLimiter struct {
	mu      sync.Mutex
	buckets map[string]*callerBucket
}

func newCallerRateLimiter() *callerRateLimiter {
	return &callerRateLimiter{
		buckets: make(map[string]*callerBucket),
	}
}

// allow checks whether caller may consume 1 token at now under (rps, burst).
// When rejected, retryAfterSeconds (>= 1) indicates when a token will be available.
func (l *callerRateLimiter) allow(key string, rps float64, burst int, now time.Time) (bool, int) {
	if rps <= 0 {
		return true, 0
	}
	if burst <= 0 {
		burst = max(1, int(math.Ceil(rps)))
	}
	bf := float64(burst)

	l.mu.Lock()
	defer l.mu.Unlock()

	b, ok := l.buckets[key]
	if !ok {
		if len(l.buckets) >= maxCallerRateBuckets {
			cutoff := now.Add(-5 * time.Minute)
			for k, existing := range l.buckets {
				if existing.lastTick.Before(cutoff) {
					delete(l.buckets, k)
				}
			}
			if len(l.buckets) >= maxCallerRateBuckets {
				for k := range l.buckets {
					delete(l.buckets, k)
					break
				}
			}
		}
		l.buckets[key] = &callerBucket{
			tokens:   bf - 1,
			lastTick: now,
			rps:      rps,
			burst:    bf,
		}
		return true, 0
	}

	if b.rps != rps || b.burst != bf {
		b.rps = rps
		b.burst = bf
		if b.tokens > bf {
			b.tokens = bf
		}
	}
	elapsed := now.Sub(b.lastTick).Seconds()
	if elapsed > 0 {
		b.tokens = min(bf, b.tokens+elapsed*rps)
		b.lastTick = now
	}
	if b.tokens >= 1.0 {
		b.tokens -= 1.0
		return true, 0
	}
	needed := (1.0 - b.tokens) / rps
	retrySec := max(1, int(math.Ceil(needed)))
	return false, retrySec
}

// enforcePolicy applies gateway-side x-conduktor-policy guardrails (allowed
// callers, required Idempotency-Key on mutations, and per-caller token-bucket
// rate limiting). Returns false when the request has already been answered.
func (g *Gateway) enforcePolicy(
	w http.ResponseWriter,
	r *http.Request,
	requestID, svcName, opScope string,
	isMutation bool,
	pol apispec.Policy,
	caller wire.Caller,
	now time.Time,
) bool {
	if !pol.AllowsCaller(caller.Application) {
		gwPolicyDeniedTotal.Inc(telemetry.Labels{"service": svcName, "reason": "caller_forbidden"})
		writeProblem(w, requestID, http.StatusForbidden, ProblemPolicyDenied, "Forbidden by policy",
			fmt.Sprintf("caller %q is not permitted to invoke this operation", caller.Application))
		return false
	}
	if isMutation && pol.RequireIdempotencyKey {
		if strings.TrimSpace(r.Header.Get(wire.IdempotencyKeyHeader)) == "" {
			gwPolicyDeniedTotal.Inc(telemetry.Labels{"service": svcName, "reason": "missing_idempotency_key"})
			writeProblem(w, requestID, http.StatusBadRequest, ProblemPolicyDenied, "Idempotency-Key required",
				"this mutation requires an Idempotency-Key header by governance policy")
			return false
		}
	}
	if pol.CallerRateLimitRPS > 0 {
		key := svcName + "\x00" + opScope + "\x00" + caller.Application
		if ok, retrySec := g.rateLimiter.allow(key, pol.CallerRateLimitRPS, pol.EffectiveCallerBurst(), now); !ok {
			gwThrottledTotal.Inc(telemetry.Labels{"service": svcName, "caller": caller.Application})
			w.Header().Set("Retry-After", strconv.Itoa(retrySec))
			writeProblem(w, requestID, http.StatusTooManyRequests, ProblemRateLimited, "Rate limit exceeded",
				fmt.Sprintf("caller %q exceeded rate limit (%.2f req/s); retry after %ds", caller.Application, pol.CallerRateLimitRPS, retrySec))
			return false
		}
	}
	return true
}
