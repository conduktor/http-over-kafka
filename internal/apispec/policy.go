package apispec

import (
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

const ExtPolicy = "x-conduktor-policy"

// CircuitBreakerPolicy configures bridge-side upstream circuit breaking.
type CircuitBreakerPolicy struct {
	FailureThreshold int
	OpenDuration     time.Duration
}

// Enabled reports whether circuit breaking is active.
func (c CircuitBreakerPolicy) Enabled() bool {
	return c.FailureThreshold > 0 && c.OpenDuration > 0
}

// AsyncRetryPolicy configures exponential backoff retries and DLQ routing for
// ModeAsync commands on the bridge.
type AsyncRetryPolicy struct {
	MaxAttempts    int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	DLQ            bool
	dlqSet         bool
}

// Policy holds merged global -> service-local -> operation-level governance and
// upstream-protection settings declared via HOK_POLICY_* or x-conduktor-policy.
type Policy struct {
	// Gateway caller & AI Agent guardrails
	RequireIdempotencyKey    bool
	requireIdempotencyKeySet bool
	AllowedCallers           []string
	CallerRateLimitRPS       float64
	CallerBurst              int

	// Bridge fragile-legacy upstream protection
	UpstreamRateLimitRPS float64
	MaxInflight          int
	CircuitBreaker       CircuitBreakerPolicy
	AsyncRetry           AsyncRetryPolicy
}

// AllowsCaller reports whether callerApp is permitted by AllowedCallers.
// An empty AllowedCallers slice allows all authenticated callers. Entries
// support exact match, "*" (all), or trailing wildcard prefix "agent-*".
func (p Policy) AllowsCaller(callerApp string) bool {
	if len(p.AllowedCallers) == 0 {
		return true
	}
	for _, pat := range p.AllowedCallers {
		if pat == "*" || pat == callerApp {
			return true
		}
		if prefix, ok := strings.CutSuffix(pat, "*"); ok && strings.HasPrefix(callerApp, prefix) {
			return true
		}
	}
	return false
}

// EffectiveCallerBurst returns CallerBurst when > 0, else max(1, ceil(CallerRateLimitRPS)).
func (p Policy) EffectiveCallerBurst() int {
	if p.CallerBurst > 0 {
		return p.CallerBurst
	}
	if p.CallerRateLimitRPS <= 0 {
		return 0
	}
	return max(1, int(math.Ceil(p.CallerRateLimitRPS)))
}

// MergePolicy overlays non-zero fields of override on top of base.
func MergePolicy(base, override Policy) Policy {
	out := base
	if len(base.AllowedCallers) > 0 {
		out.AllowedCallers = slices.Clone(base.AllowedCallers)
	}
	if override.requireIdempotencyKeySet {
		out.RequireIdempotencyKey = override.RequireIdempotencyKey
		out.requireIdempotencyKeySet = true
	} else if override.RequireIdempotencyKey {
		out.RequireIdempotencyKey = true
		out.requireIdempotencyKeySet = true
	}
	if len(override.AllowedCallers) > 0 {
		out.AllowedCallers = slices.Clone(override.AllowedCallers)
	}
	if override.CallerRateLimitRPS > 0 {
		out.CallerRateLimitRPS = override.CallerRateLimitRPS
	}
	if override.CallerBurst > 0 {
		out.CallerBurst = override.CallerBurst
	}
	if override.UpstreamRateLimitRPS > 0 {
		out.UpstreamRateLimitRPS = override.UpstreamRateLimitRPS
	}
	if override.MaxInflight > 0 {
		out.MaxInflight = override.MaxInflight
	}
	if override.CircuitBreaker.FailureThreshold > 0 {
		out.CircuitBreaker.FailureThreshold = override.CircuitBreaker.FailureThreshold
		if out.CircuitBreaker.OpenDuration <= 0 {
			out.CircuitBreaker.OpenDuration = 10 * time.Second
		}
	}
	if override.CircuitBreaker.OpenDuration > 0 {
		out.CircuitBreaker.OpenDuration = override.CircuitBreaker.OpenDuration
	}
	if override.AsyncRetry.MaxAttempts > 0 {
		out.AsyncRetry.MaxAttempts = override.AsyncRetry.MaxAttempts
		if out.AsyncRetry.InitialBackoff <= 0 {
			out.AsyncRetry.InitialBackoff = 200 * time.Millisecond
		}
		if out.AsyncRetry.MaxBackoff <= 0 {
			out.AsyncRetry.MaxBackoff = 5 * time.Second
		}
	}
	if override.AsyncRetry.InitialBackoff > 0 {
		out.AsyncRetry.InitialBackoff = override.AsyncRetry.InitialBackoff
	}
	if override.AsyncRetry.MaxBackoff > 0 {
		out.AsyncRetry.MaxBackoff = override.AsyncRetry.MaxBackoff
	}
	if override.AsyncRetry.dlqSet {
		out.AsyncRetry.DLQ = override.AsyncRetry.DLQ
		out.AsyncRetry.dlqSet = true
	} else if override.AsyncRetry.DLQ {
		out.AsyncRetry.DLQ = true
		out.AsyncRetry.dlqSet = true
	}
	return out
}

func parsePolicyExt(v any) (Policy, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return Policy{}, errors.New("must be an object")
	}
	allowedFields := []string{
		"requireIdempotencyKey",
		"allowedCallers",
		"callerRateLimitRPS",
		"callerBurst",
		"upstreamRateLimitRPS",
		"maxInflight",
		"circuitBreaker",
		"asyncRetry",
	}
	for k := range m {
		if !slices.Contains(allowedFields, k) {
			return Policy{}, fmt.Errorf("unknown field %q", k)
		}
	}

	var p Policy
	if raw, has := m["requireIdempotencyKey"]; has {
		b, isBool := raw.(bool)
		if !isBool {
			return Policy{}, errors.New("requireIdempotencyKey must be a boolean")
		}
		p.RequireIdempotencyKey = b
		p.requireIdempotencyKeySet = true
	}
	if raw, has := m["allowedCallers"]; has {
		arr, isArr := raw.([]any)
		if !isArr || len(arr) == 0 {
			return Policy{}, errors.New("allowedCallers must be a non-empty array of caller names")
		}
		for _, item := range arr {
			s, isStr := item.(string)
			s = strings.TrimSpace(s)
			if !isStr || s == "" {
				return Policy{}, errors.New("allowedCallers entries must be non-empty strings")
			}
			p.AllowedCallers = append(p.AllowedCallers, s)
		}
	}
	if raw, has := m["callerRateLimitRPS"]; has {
		f, err := parsePositiveFloat("callerRateLimitRPS", raw)
		if err != nil {
			return Policy{}, err
		}
		p.CallerRateLimitRPS = f
	}
	if raw, has := m["callerBurst"]; has {
		n, err := parsePositiveIntField("callerBurst", raw)
		if err != nil {
			return Policy{}, err
		}
		p.CallerBurst = n
	}
	if raw, has := m["upstreamRateLimitRPS"]; has {
		f, err := parsePositiveFloat("upstreamRateLimitRPS", raw)
		if err != nil {
			return Policy{}, err
		}
		p.UpstreamRateLimitRPS = f
	}
	if raw, has := m["maxInflight"]; has {
		n, err := parsePositiveIntField("maxInflight", raw)
		if err != nil {
			return Policy{}, err
		}
		p.MaxInflight = n
	}
	if raw, has := m["circuitBreaker"]; has {
		cbMap, isMap := raw.(map[string]any)
		if !isMap {
			return Policy{}, errors.New("circuitBreaker must be an object")
		}
		for k := range cbMap {
			if k != "failureThreshold" && k != "openDuration" {
				return Policy{}, fmt.Errorf("circuitBreaker: unknown field %q", k)
			}
		}
		if ftRaw, hasFT := cbMap["failureThreshold"]; hasFT {
			n, err := parsePositiveIntField("circuitBreaker.failureThreshold", ftRaw)
			if err != nil {
				return Policy{}, err
			}
			p.CircuitBreaker.FailureThreshold = n
		}
		if odRaw, hasOD := cbMap["openDuration"]; hasOD {
			d, err := parsePositiveDur("circuitBreaker.openDuration", odRaw)
			if err != nil {
				return Policy{}, err
			}
			p.CircuitBreaker.OpenDuration = d
		}
		if p.CircuitBreaker.FailureThreshold > 0 && p.CircuitBreaker.OpenDuration == 0 {
			p.CircuitBreaker.OpenDuration = 10 * time.Second
		}
	}
	if raw, has := m["asyncRetry"]; has {
		arMap, isMap := raw.(map[string]any)
		if !isMap {
			return Policy{}, errors.New("asyncRetry must be an object")
		}
		for k := range arMap {
			if !slices.Contains([]string{"maxAttempts", "initialBackoff", "maxBackoff", "dlq"}, k) {
				return Policy{}, fmt.Errorf("asyncRetry: unknown field %q", k)
			}
		}
		if maRaw, hasMA := arMap["maxAttempts"]; hasMA {
			n, err := parsePositiveIntField("asyncRetry.maxAttempts", maRaw)
			if err != nil {
				return Policy{}, err
			}
			p.AsyncRetry.MaxAttempts = n
		}
		if ibRaw, hasIB := arMap["initialBackoff"]; hasIB {
			d, err := parsePositiveDur("asyncRetry.initialBackoff", ibRaw)
			if err != nil {
				return Policy{}, err
			}
			p.AsyncRetry.InitialBackoff = d
		}
		if mbRaw, hasMB := arMap["maxBackoff"]; hasMB {
			d, err := parsePositiveDur("asyncRetry.maxBackoff", mbRaw)
			if err != nil {
				return Policy{}, err
			}
			p.AsyncRetry.MaxBackoff = d
		}
		if dlqRaw, hasDLQ := arMap["dlq"]; hasDLQ {
			b, isBool := dlqRaw.(bool)
			if !isBool {
				return Policy{}, errors.New("asyncRetry.dlq must be a boolean")
			}
			p.AsyncRetry.DLQ = b
			p.AsyncRetry.dlqSet = true
		}
		if p.AsyncRetry.MaxAttempts > 0 {
			if p.AsyncRetry.InitialBackoff == 0 {
				p.AsyncRetry.InitialBackoff = 200 * time.Millisecond
			}
			if p.AsyncRetry.MaxBackoff == 0 {
				p.AsyncRetry.MaxBackoff = max(5*time.Second, p.AsyncRetry.InitialBackoff)
			}
		}
	}
	return p, nil
}

func parsePositiveFloat(field string, v any) (float64, error) {
	switch x := v.(type) {
	case float64:
		if x <= 0 || math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, fmt.Errorf("%s must be a positive number", field)
		}
		return x, nil
	case int:
		if x <= 0 {
			return 0, fmt.Errorf("%s must be a positive number", field)
		}
		return float64(x), nil
	default:
		return 0, fmt.Errorf("%s must be a positive number", field)
	}
}

func parsePositiveDur(field string, v any) (time.Duration, error) {
	s, ok := v.(string)
	if !ok {
		return 0, fmt.Errorf("%s must be a duration string (e.g. 5s)", field)
	}
	d, err := time.ParseDuration(strings.TrimSpace(s))
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s: want a positive duration (e.g. 5s)", field)
	}
	return d, nil
}

// PolicyFromEnv loads global platform policy defaults from HOK_POLICY_* environment variables.
func PolicyFromEnv() (Policy, error) {
	var p Policy
	var errs []error

	if v := strings.TrimSpace(os.Getenv("HOK_POLICY_REQUIRE_IDEMPOTENCY_KEY")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("HOK_POLICY_REQUIRE_IDEMPOTENCY_KEY: %w", err))
		} else {
			p.RequireIdempotencyKey = b
			p.requireIdempotencyKeySet = true
		}
	}
	if v := strings.TrimSpace(os.Getenv("HOK_POLICY_ALLOWED_CALLERS")); v != "" {
		for item := range strings.SplitSeq(v, ",") {
			if s := strings.TrimSpace(item); s != "" {
				p.AllowedCallers = append(p.AllowedCallers, s)
			}
		}
	}
	parseFloatEnv := func(env string, dst *float64) {
		if v := strings.TrimSpace(os.Getenv(env)); v != "" {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil || f <= 0 || math.IsNaN(f) || math.IsInf(f, 0) {
				errs = append(errs, fmt.Errorf("%s %q: want a positive number", env, v))
			} else {
				*dst = f
			}
		}
	}
	parseIntEnv := func(env string, dst *int) {
		if v := strings.TrimSpace(os.Getenv(env)); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				errs = append(errs, fmt.Errorf("%s %q: want a positive integer", env, v))
			} else {
				*dst = n
			}
		}
	}
	parseDurEnv := func(env string, dst *time.Duration) {
		if v := strings.TrimSpace(os.Getenv(env)); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil || d <= 0 {
				errs = append(errs, fmt.Errorf("%s %q: want a positive duration", env, v))
			} else {
				*dst = d
			}
		}
	}

	parseFloatEnv("HOK_POLICY_CALLER_RATE_LIMIT_RPS", &p.CallerRateLimitRPS)
	parseIntEnv("HOK_POLICY_CALLER_BURST", &p.CallerBurst)
	parseFloatEnv("HOK_POLICY_UPSTREAM_RATE_LIMIT_RPS", &p.UpstreamRateLimitRPS)
	parseIntEnv("HOK_POLICY_MAX_INFLIGHT", &p.MaxInflight)
	parseIntEnv("HOK_POLICY_CB_FAILURE_THRESHOLD", &p.CircuitBreaker.FailureThreshold)
	parseDurEnv("HOK_POLICY_CB_OPEN_DURATION", &p.CircuitBreaker.OpenDuration)
	if p.CircuitBreaker.FailureThreshold > 0 && p.CircuitBreaker.OpenDuration == 0 {
		p.CircuitBreaker.OpenDuration = 10 * time.Second
	}
	parseIntEnv("HOK_POLICY_ASYNC_MAX_ATTEMPTS", &p.AsyncRetry.MaxAttempts)
	parseDurEnv("HOK_POLICY_ASYNC_INITIAL_BACKOFF", &p.AsyncRetry.InitialBackoff)
	parseDurEnv("HOK_POLICY_ASYNC_MAX_BACKOFF", &p.AsyncRetry.MaxBackoff)
	if v := strings.TrimSpace(os.Getenv("HOK_POLICY_ASYNC_DLQ")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("HOK_POLICY_ASYNC_DLQ: %w", err))
		} else {
			p.AsyncRetry.DLQ = b
			p.AsyncRetry.dlqSet = true
		}
	}
	if p.AsyncRetry.MaxAttempts > 0 {
		if p.AsyncRetry.InitialBackoff == 0 {
			p.AsyncRetry.InitialBackoff = 200 * time.Millisecond
		}
		if p.AsyncRetry.MaxBackoff == 0 {
			p.AsyncRetry.MaxBackoff = max(5*time.Second, p.AsyncRetry.InitialBackoff)
		}
	}
	return p, errors.Join(errs...)
}
