package apispec

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"
)

const (
	ExtWebhook  = "x-conduktor-webhook"
	ExtCallback = "x-conduktor-callback"

	WebhookProviderStripe  = "stripe"
	WebhookProviderGitHub  = "github"
	WebhookProviderShopify = "shopify"
	WebhookProviderSlack   = "slack"
	WebhookProviderHMAC    = "hmac-sha256"
)

// WebhookConfig configures inbound HMAC signature verification, replay-window
// enforcement, and automatic Idempotency-Key extraction on a mutation route.
type WebhookConfig struct {
	Provider             string
	SecretRef            string
	SignatureHeader      string
	TimestampHeader      string
	MaxSkew              time.Duration
	IdempotencyKeyHeader string
	IdempotencyKeyField  string
	Caller               string
}

// CallbackConfig configures outbound completion webhook delivery for a
// ModeAsync mutation operation.
type CallbackConfig struct {
	URL       string
	SecretRef string
}

func parseWebhookExt(v any) (*WebhookConfig, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("must be an object")
	}
	allowed := []string{
		"provider",
		"secretRef",
		"signatureHeader",
		"timestampHeader",
		"maxSkew",
		"idempotencyKeyHeader",
		"idempotencyKeyField",
		"caller",
	}
	for k := range m {
		if !slices.Contains(allowed, k) {
			return nil, fmt.Errorf("unknown field %q", k)
		}
	}

	prov, _ := m["provider"].(string)
	prov = strings.ToLower(strings.TrimSpace(prov))
	if prov == "" {
		prov = WebhookProviderHMAC
	}
	switch prov {
	case WebhookProviderStripe, WebhookProviderGitHub, WebhookProviderShopify, WebhookProviderSlack, WebhookProviderHMAC:
	default:
		return nil, fmt.Errorf("provider %q: must be stripe, github, shopify, slack, or hmac-sha256", prov)
	}

	secRef, _ := m["secretRef"].(string)
	secRef = strings.TrimSpace(secRef)
	if secRef == "" {
		return nil, errors.New("secretRef is required")
	}

	wh := &WebhookConfig{
		Provider:  prov,
		SecretRef: secRef,
		MaxSkew:   5 * time.Minute,
		Caller:    "webhook:" + prov,
	}

	// Apply provider defaults before explicit overrides.
	switch prov {
	case WebhookProviderStripe:
		wh.SignatureHeader = "Stripe-Signature"
		wh.IdempotencyKeyField = "$.id"
	case WebhookProviderGitHub:
		wh.SignatureHeader = "X-Hub-Signature-256"
		wh.IdempotencyKeyHeader = "X-GitHub-Delivery"
	case WebhookProviderShopify:
		wh.SignatureHeader = "X-Shopify-Hmac-Sha256"
		wh.IdempotencyKeyHeader = "X-Shopify-Webhook-Id"
	case WebhookProviderSlack:
		wh.SignatureHeader = "X-Slack-Signature"
		wh.TimestampHeader = "X-Slack-Request-Timestamp"
		wh.IdempotencyKeyField = "$.event_id"
	default:
		wh.SignatureHeader = "X-Webhook-Signature"
	}

	if raw, has := m["signatureHeader"]; has {
		s, isStr := raw.(string)
		s = strings.TrimSpace(s)
		if !isStr || s == "" {
			return nil, errors.New("signatureHeader must be a non-empty string")
		}
		wh.SignatureHeader = s
	}
	if raw, has := m["timestampHeader"]; has {
		s, isStr := raw.(string)
		s = strings.TrimSpace(s)
		if !isStr || s == "" {
			return nil, errors.New("timestampHeader must be a non-empty string")
		}
		wh.TimestampHeader = s
	}
	if raw, has := m["maxSkew"]; has {
		d, err := parsePositiveDur("maxSkew", raw)
		if err != nil {
			return nil, err
		}
		wh.MaxSkew = d
	}
	if raw, has := m["idempotencyKeyHeader"]; has {
		s, isStr := raw.(string)
		s = strings.TrimSpace(s)
		if !isStr {
			return nil, errors.New("idempotencyKeyHeader must be a string")
		}
		wh.IdempotencyKeyHeader = s
	}
	if raw, has := m["idempotencyKeyField"]; has {
		s, isStr := raw.(string)
		s = strings.TrimSpace(s)
		if !isStr || (s != "" && !strings.HasPrefix(s, "$.")) {
			return nil, errors.New("idempotencyKeyField must start with \"$.\" (e.g. $.id)")
		}
		wh.IdempotencyKeyField = s
	}
	if raw, has := m["caller"]; has {
		s, isStr := raw.(string)
		s = strings.TrimSpace(s)
		if !isStr || s == "" {
			return nil, errors.New("caller must be a non-empty string")
		}
		wh.Caller = s
	}
	return wh, nil
}

func parseCallbackExt(v any) (*CallbackConfig, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("must be an object")
	}
	for k := range m {
		if k != "url" && k != "secretRef" {
			return nil, fmt.Errorf("unknown field %q", k)
		}
	}
	cb := &CallbackConfig{}
	if rawURL, has := m["url"]; has {
		s, isStr := rawURL.(string)
		s = strings.TrimSpace(s)
		if !isStr || s == "" {
			return nil, errors.New("url must be a non-empty http(s) URL string")
		}
		u, err := url.Parse(s)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("invalid callback url %q: want http(s)://host[/path]", s)
		}
		cb.URL = s
	}
	if rawSec, has := m["secretRef"]; has {
		s, isStr := rawSec.(string)
		s = strings.TrimSpace(s)
		if !isStr || s == "" {
			return nil, errors.New("secretRef must be a non-empty string")
		}
		cb.SecretRef = s
	}
	return cb, nil
}

// ParseWebhookSecrets parses HOK_WEBHOOK_SECRETS ("ref1=secretA|secretOld,ref2=secretB")
// into a map of secretRef -> list of active rotated secrets.
func ParseWebhookSecrets(raw string) (map[string][]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	out := map[string][]string{}
	for entry := range strings.SplitSeq(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		ref, val, ok := strings.Cut(entry, "=")
		ref = strings.TrimSpace(ref)
		val = strings.TrimSpace(val)
		if !ok || ref == "" || val == "" {
			return nil, fmt.Errorf("webhook secret entry %q: want <secretRef>=<secret>[|<rotatedSecret>]", entry)
		}
		var secrets []string
		for s := range strings.SplitSeq(val, "|") {
			if s = strings.TrimSpace(s); s != "" {
				secrets = append(secrets, s)
			}
		}
		if len(secrets) == 0 {
			return nil, fmt.Errorf("webhook secret %q has empty secret material", ref)
		}
		out[ref] = secrets
	}
	return out, nil
}
