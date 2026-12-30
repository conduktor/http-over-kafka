package bridge

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/wire"
)

const (
	circuitClosed   = 0
	circuitOpen     = 1
	circuitHalfOpen = 2
)

// upstreamController coordinates service-wide upstream rate limiting, dynamic
// concurrency caps, and circuit breaking across all partition workers of a Bridge.
type upstreamController struct {
	b *Bridge

	inflightMu     sync.Mutex
	inflightActive int
	inflightNotify chan struct{}
	inflightGauge  atomic.Int64

	rateMu     sync.Mutex
	rateTokens float64
	rateLast   time.Time
	rateRPS    float64

	cbMu               sync.Mutex
	cbState            int
	cbConsecutiveFails int
	cbOpenedUntil      time.Time
	cbProbeInFlight    bool
	cbTripSeq          uint64
	cbOpenTimer        *time.Timer
	cbNotify           chan struct{}
}

func newUpstreamController(b *Bridge) *upstreamController {
	return &upstreamController{
		b:              b,
		inflightNotify: make(chan struct{}),
		cbNotify:       make(chan struct{}),
	}
}

func (c *upstreamController) currentInflight() int64 {
	return c.inflightGauge.Load()
}

func (c *upstreamController) circuitState() int {
	c.cbMu.Lock()
	defer c.cbMu.Unlock()
	return c.cbState
}

func (c *upstreamController) isCircuitOpen() bool {
	c.cbMu.Lock()
	defer c.cbMu.Unlock()
	return c.cbState != circuitClosed
}

func (c *upstreamController) acquireInflight(ctx context.Context, stopCh <-chan struct{}, maxCap int) bool {
	if maxCap <= 0 {
		c.inflightGauge.Add(1)
		return true
	}
	for {
		c.inflightMu.Lock()
		if c.inflightActive < maxCap {
			c.inflightActive++
			c.inflightMu.Unlock()
			c.inflightGauge.Add(1)
			return true
		}
		waitCh := c.inflightNotify
		c.inflightMu.Unlock()

		select {
		case <-waitCh:
		case <-stopCh:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

func (c *upstreamController) releaseInflight(capped bool) {
	c.inflightGauge.Add(-1)
	if !capped {
		return
	}
	c.inflightMu.Lock()
	if c.inflightActive > 0 {
		c.inflightActive--
	}
	close(c.inflightNotify)
	c.inflightNotify = make(chan struct{})
	c.inflightMu.Unlock()
}

// paceUpstream reserves a token at rps. If the required wait would exceed
// maxWaitUntil (when non-zero), it returns exceeded=true without consuming a token.
func (c *upstreamController) paceUpstream(
	ctx context.Context,
	stopCh <-chan struct{},
	rps float64,
	maxWaitUntil time.Time,
) (waited bool, exceeded bool, ok bool) {
	if rps <= 0 {
		return false, false, true
	}
	burst := max(1.0, math.Ceil(rps))

	c.rateMu.Lock()
	now := c.b.now()
	if c.rateLast.IsZero() || c.rateRPS != rps {
		c.rateRPS = rps
		c.rateTokens = burst
		c.rateLast = now
	} else if elapsed := now.Sub(c.rateLast).Seconds(); elapsed > 0 {
		c.rateTokens = min(burst, c.rateTokens+elapsed*rps)
		c.rateLast = now
	}

	var delay time.Duration
	if c.rateTokens >= 1.0 {
		c.rateTokens -= 1.0
		c.rateMu.Unlock()
		return false, false, true
	}
	neededSec := (1.0 - c.rateTokens) / rps
	delay = time.Duration(neededSec * float64(time.Second))
	if !maxWaitUntil.IsZero() && now.Add(delay).After(maxWaitUntil) {
		c.rateMu.Unlock()
		return false, true, true
	}
	c.rateTokens -= 1.0
	c.rateMu.Unlock()

	c.b.metrics.throttled.Inc()
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true, false, true
	case <-stopCh:
		return true, false, false
	case <-ctx.Done():
		return true, false, false
	}
}

func (c *upstreamController) syncWouldRejectOnOpenCircuit(cb apispec.CircuitBreakerPolicy) bool {
	if !cb.Enabled() {
		return false
	}
	c.cbMu.Lock()
	defer c.cbMu.Unlock()
	now := c.b.now()
	if c.cbState == circuitOpen && now.Before(c.cbOpenedUntil) {
		return true
	}
	if c.cbState == circuitHalfOpen && c.cbProbeInFlight {
		return true
	}
	return false
}

// beforeCall gates an upstream call against the circuit breaker.
func (c *upstreamController) beforeCall(
	ctx context.Context,
	stopCh <-chan struct{},
	cb apispec.CircuitBreakerPolicy,
	isAsync bool,
	maxWaitUntil time.Time,
) (probe bool, rejected bool, ok bool) {
	if !cb.Enabled() {
		return false, false, true
	}
	for {
		c.cbMu.Lock()
		now := c.b.now()
		switch c.cbState {
		case circuitClosed:
			c.cbMu.Unlock()
			return false, false, true

		case circuitOpen:
			if !now.Before(c.cbOpenedUntil) {
				c.cbState = circuitHalfOpen
				c.cbProbeInFlight = true
				c.cbMu.Unlock()
				return true, false, true
			}
			if !isAsync {
				c.cbMu.Unlock()
				return false, true, true
			}
			if !maxWaitUntil.IsZero() && c.cbOpenedUntil.After(maxWaitUntil) {
				c.cbMu.Unlock()
				return false, true, true
			}
			waitDur := c.cbOpenedUntil.Sub(now)
			notifyCh := c.cbNotify
			c.cbMu.Unlock()

			timer := time.NewTimer(waitDur)
			select {
			case <-timer.C:
			case <-notifyCh:
				timer.Stop()
			case <-stopCh:
				timer.Stop()
				return false, false, false
			case <-ctx.Done():
				timer.Stop()
				return false, false, false
			}

		case circuitHalfOpen:
			if !c.cbProbeInFlight {
				c.cbProbeInFlight = true
				c.cbMu.Unlock()
				return true, false, true
			}
			if !isAsync {
				c.cbMu.Unlock()
				return false, true, true
			}
			notifyCh := c.cbNotify
			c.cbMu.Unlock()

			select {
			case <-notifyCh:
			case <-stopCh:
				return false, false, false
			case <-ctx.Done():
				return false, false, false
			}
		}
	}
}

func isTransientUpstreamFailure(resp wire.Response) bool {
	if resp.Fault == wire.FaultUpstreamUnavailable || resp.Fault == wire.FaultOutcomeUnknown {
		return true
	}
	return resp.Status == 502 || resp.Status == 503 || resp.Status == 504
}

func (c *upstreamController) allTransportedAsync() bool {
	spec := c.b.currentSpec()
	if spec == nil {
		return false
	}
	hasAsync := false
	for _, op := range spec.Operations() {
		if !op.Transported() || op.Mode == apispec.ModeObserve {
			continue
		}
		if op.Mode != apispec.ModeAsync {
			return false
		}
		hasAsync = true
	}
	return hasAsync
}

func (c *upstreamController) recordOutcome(cb apispec.CircuitBreakerPolicy, probe bool, resp wire.Response) {
	if !cb.Enabled() {
		return
	}
	failed := isTransientUpstreamFailure(resp)
	var pauseAction *bool
	pausePartitionsOnOpen := c.allTransportedAsync()

	c.cbMu.Lock()
	if !failed {
		c.cbConsecutiveFails = 0
		if probe {
			c.cbProbeInFlight = false
		}
		if c.cbOpenTimer != nil {
			c.cbOpenTimer.Stop()
			c.cbOpenTimer = nil
		}
		if c.cbState != circuitClosed {
			c.cbState = circuitClosed
			close(c.cbNotify)
			c.cbNotify = make(chan struct{})
			unpause := false
			pauseAction = &unpause
		}
	} else {
		c.cbConsecutiveFails++
		if probe {
			c.cbProbeInFlight = false
		}
		if probe || c.cbConsecutiveFails >= cb.FailureThreshold {
			wasClosed := c.cbState == circuitClosed
			c.cbState = circuitOpen
			c.cbOpenedUntil = c.b.now().Add(cb.OpenDuration)
			c.cbTripSeq++
			seq := c.cbTripSeq
			if c.cbOpenTimer != nil {
				c.cbOpenTimer.Stop()
			}
			c.cbOpenTimer = time.AfterFunc(cb.OpenDuration, func() {
				c.onOpenTimerElapsed(seq)
			})
			close(c.cbNotify)
			c.cbNotify = make(chan struct{})
			if wasClosed {
				c.b.metrics.circuitTrips.Inc()
			}
			if pausePartitionsOnOpen {
				pause := true
				pauseAction = &pause
			}
		}
	}
	c.cbMu.Unlock()

	if pauseAction != nil {
		if *pauseAction {
			c.b.log.Warn("upstream circuit breaker opened; pausing Kafka command partitions",
				"openDuration", cb.OpenDuration)
		} else {
			c.b.log.Info("upstream circuit breaker closed; resuming Kafka command partitions")
		}
		c.b.setCircuitPaused(*pauseAction)
	} else if failed && cb.Enabled() {
		c.cbMu.Lock()
		isOpen := c.cbState == circuitOpen
		c.cbMu.Unlock()
		if isOpen {
			c.b.log.Warn("upstream circuit breaker opened; fail-fast enabled for sync operations",
				"openDuration", cb.OpenDuration)
		}
	}
}

func (c *upstreamController) onOpenTimerElapsed(seq uint64) {
	c.cbMu.Lock()
	if c.cbTripSeq != seq || c.cbState != circuitOpen {
		c.cbMu.Unlock()
		return
	}
	close(c.cbNotify)
	c.cbNotify = make(chan struct{})
	c.cbMu.Unlock()
	// Resume Kafka fetch partitions when openDuration elapses so a half-open
	// probe record can be fetched and tested against Service B.
	c.b.setCircuitPaused(false)
}

func shouldRetryAsync(op *apispec.Operation, resp wire.Response) bool {
	if resp.Fault == wire.FaultUpstreamUnavailable {
		// Nothing ever reached B (dial/connect failed before GotConn): safe to
		// retry even for non-replayable POST operations.
		return true
	}
	if !op.Replayable() {
		return false
	}
	if resp.Fault == wire.FaultOutcomeUnknown {
		return true
	}
	return resp.Status == 429 || resp.Status == 502 || resp.Status == 503 || resp.Status == 504
}

func computeAsyncBackoff(pol apispec.AsyncRetryPolicy, try int) time.Duration {
	initDur := pol.InitialBackoff
	if initDur <= 0 {
		initDur = 200 * time.Millisecond
	}
	maxDur := pol.MaxBackoff
	if maxDur <= 0 {
		maxDur = max(5*time.Second, initDur)
	}
	d := initDur
	for i := 1; i < try; i++ {
		if d >= maxDur/2 {
			return maxDur
		}
		d *= 2
	}
	return min(d, maxDur)
}
