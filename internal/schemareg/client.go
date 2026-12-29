// Package schemareg registers derived event JSON Schemas with Confluent Schema
// Registry and Conduktor Schema Registry Proxy endpoints.
package schemareg

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/asyncapi"
)

const (
	EnvURL             = "HOK_SCHEMA_REGISTRY_URL"
	EnvUser            = "HOK_SCHEMA_REGISTRY_USER"
	EnvPass            = "HOK_SCHEMA_REGISTRY_PASS"         //nolint:gosec // G101: environment variable name, not a credential
	EnvBearerToken     = "HOK_SCHEMA_REGISTRY_BEARER_TOKEN" //nolint:gosec // G101: environment variable name, not a credential
	EnvCACert          = "HOK_SCHEMA_REGISTRY_CA_CERT"
	EnvSubjectStrategy = "HOK_SCHEMA_REGISTRY_SUBJECT_STRATEGY"

	schemaRegistryMediaType = "application/vnd.schemaregistry.v1+json"
)

// SubjectStrategy controls how Kafka topics and event types map to Schema
// Registry subject names.
type SubjectStrategy string

const (
	// StrategyAuto (default) uses TopicNameStrategy (<topic>-value) when a
	// topic carries a single event type, and TopicRecordNameStrategy
	// (<topic>-<eventType>-value) when multiple event types share a topic.
	StrategyAuto SubjectStrategy = "auto"
	// StrategyTopicName always uses <topic>-value.
	StrategyTopicName SubjectStrategy = "topic"
	// StrategyTopicRecordName always uses <topic>-<eventType>-value.
	StrategyTopicRecordName SubjectStrategy = "topic-record"
	// StrategyRecordName always uses <eventType>.
	StrategyRecordName SubjectStrategy = "record"
)

// ParseSubjectStrategy validates a subject naming strategy string.
func ParseSubjectStrategy(s string) (SubjectStrategy, error) {
	switch SubjectStrategy(strings.ToLower(strings.TrimSpace(s))) {
	case "", StrategyAuto:
		return StrategyAuto, nil
	case StrategyTopicName, "topicnamestrategy":
		return StrategyTopicName, nil
	case StrategyTopicRecordName, "topicrecordnamestrategy":
		return StrategyTopicRecordName, nil
	case StrategyRecordName, "recordnamestrategy":
		return StrategyRecordName, nil
	default:
		return "", fmt.Errorf("schemareg: unknown subject strategy %q (want auto, topic, topic-record, or record)", s)
	}
}

// SubjectForEvent resolves the Schema Registry value subject for an event given
// the strategy and how many distinct event types share its topic.
func SubjectForEvent(strategy SubjectStrategy, topic, eventType string, topicEventTypeCount int) string {
	switch strategy {
	case StrategyTopicName:
		return topic + "-value"
	case StrategyTopicRecordName:
		return topic + "-" + eventType + "-value"
	case StrategyRecordName:
		return eventType
	default: // StrategyAuto
		if topicEventTypeCount > 1 {
			return topic + "-" + eventType + "-value"
		}
		return topic + "-value"
	}
}

// Config configures a Confluent-compatible Schema Registry HTTP client.
type Config struct {
	URL             string
	Username        string
	Password        string
	BearerToken     string
	CACertFile      string
	CACertPEM       []byte
	SubjectStrategy SubjectStrategy
	HTTPClient      *http.Client
}

// ConfigFromEnv builds a Config from HOK_SCHEMA_REGISTRY_* environment variables.
func ConfigFromEnv() (Config, error) {
	strategy, err := ParseSubjectStrategy(os.Getenv(EnvSubjectStrategy))
	if err != nil {
		return Config{}, err
	}
	return Config{
		URL:             strings.TrimSpace(os.Getenv(EnvURL)),
		Username:        os.Getenv(EnvUser),
		Password:        os.Getenv(EnvPass),
		BearerToken:     strings.TrimSpace(os.Getenv(EnvBearerToken)),
		CACertFile:      strings.TrimSpace(os.Getenv(EnvCACert)),
		SubjectStrategy: strategy,
	}, nil
}

// ClientFromEnv constructs a Schema Registry client from environment variables.
// When HOK_SCHEMA_REGISTRY_URL is unset, it returns (nil, nil) so callers can
// treat registration as an optional startup hook.
func ClientFromEnv() (*Client, error) {
	cfg, err := ConfigFromEnv()
	if err != nil {
		return nil, err
	}
	if cfg.URL == "" {
		return nil, nil
	}
	return NewClient(cfg)
}

// Client speaks the Confluent Schema Registry v1 HTTP API.
type Client struct {
	baseURL  string
	user     string
	pass     string
	bearer   string
	strategy SubjectStrategy
	http     *http.Client
}

// NewClient validates cfg and constructs a Client.
func NewClient(cfg Config) (*Client, error) {
	rawURL := strings.TrimSpace(cfg.URL)
	if rawURL == "" {
		return nil, errors.New("schemareg: registry URL is required")
	}
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("schemareg: invalid registry URL %q", rawURL)
	}
	strategy, err := ParseSubjectStrategy(string(cfg.SubjectStrategy))
	if err != nil {
		return nil, err
	}

	hc := cfg.HTTPClient
	if hc == nil {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		caPEM := cfg.CACertPEM
		if len(caPEM) == 0 && cfg.CACertFile != "" {
			caPEM, err = os.ReadFile(cfg.CACertFile)
			if err != nil {
				return nil, fmt.Errorf("schemareg: read CA cert %q: %w", cfg.CACertFile, err)
			}
		}
		if len(caPEM) > 0 {
			pool, err := x509.SystemCertPool()
			if err != nil || pool == nil {
				pool = x509.NewCertPool()
			}
			if !pool.AppendCertsFromPEM(caPEM) {
				return nil, errors.New("schemareg: failed to parse PEM certificates in CA bundle")
			}
			transport.TLSClientConfig = &tls.Config{
				MinVersion: tls.VersionTLS12,
				RootCAs:    pool,
			}
		}
		hc = &http.Client{
			Timeout:   15 * time.Second,
			Transport: transport,
		}
	}

	return &Client{
		baseURL:  strings.TrimRight(rawURL, "/"),
		user:     cfg.Username,
		pass:     cfg.Password,
		bearer:   cfg.BearerToken,
		strategy: strategy,
		http:     hc,
	}, nil
}

// SubjectStrategy returns the client's configured subject naming strategy.
func (c *Client) SubjectStrategy() SubjectStrategy { return c.strategy }

// RegistryError is a structured error returned by Confluent Schema Registry.
type RegistryError struct {
	StatusCode int
	ErrorCode  int    `json:"error_code"`
	Message    string `json:"message"`
}

func (e *RegistryError) Error() string {
	if e.ErrorCode != 0 {
		return fmt.Sprintf("schemareg: HTTP %d (code %d): %s", e.StatusCode, e.ErrorCode, e.Message)
	}
	return fmt.Sprintf("schemareg: HTTP %d: %s", e.StatusCode, e.Message)
}

type registerRequest struct {
	SchemaType string `json:"schemaType"`
	Schema     string `json:"schema"`
}

type registerResponse struct {
	ID int `json:"id"`
}

// RegisterJSONSchema registers a JSON Schema string under subject via
// POST /subjects/{subject}/versions and returns the assigned global schema ID.
func (c *Client) RegisterJSONSchema(ctx context.Context, subject string, schemaJSON []byte) (int, error) {
	if strings.TrimSpace(subject) == "" {
		return 0, errors.New("schemareg: subject is required")
	}
	if len(schemaJSON) == 0 {
		return 0, errors.New("schemareg: schema JSON is empty")
	}

	// Compact and validate JSON before transmitting.
	var compact bytes.Buffer
	if err := json.Compact(&compact, schemaJSON); err != nil {
		return 0, fmt.Errorf("schemareg: invalid JSON schema for %q: %w", subject, err)
	}

	payload, err := json.Marshal(registerRequest{
		SchemaType: "JSON",
		Schema:     compact.String(),
	})
	if err != nil {
		return 0, err
	}

	endpoint := c.baseURL + "/subjects/" + url.PathEscape(subject) + "/versions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", schemaRegistryMediaType)
	req.Header.Set("Accept", schemaRegistryMediaType+", application/json")
	c.applyAuth(req)

	resp, err := c.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("schemareg: register %q: %w", subject, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return 0, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var regErr RegistryError
		if json.Unmarshal(body, &regErr) == nil && (regErr.Message != "" || regErr.ErrorCode != 0) {
			regErr.StatusCode = resp.StatusCode
			return 0, &regErr
		}
		return 0, &RegistryError{
			StatusCode: resp.StatusCode,
			Message:    strings.TrimSpace(string(body)),
		}
	}

	var out registerResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return 0, fmt.Errorf("schemareg: decode response for %q: %w", subject, err)
	}
	return out.ID, nil
}

func (c *Client) applyAuth(req *http.Request) {
	switch {
	case c.bearer != "":
		req.Header.Set("Authorization", "Bearer "+c.bearer)
	case c.user != "" || c.pass != "":
		req.SetBasicAuth(c.user, c.pass)
	}
}

// Registration records one derived event JSON Schema registered with a Schema Registry.
type Registration struct {
	Subject     string `json:"subject"`
	SchemaID    int    `json:"schemaId"`
	Topic       string `json:"topic"`
	EventType   string `json:"eventType"`
	OperationID string `json:"operationId"`
	Schema      []byte `json:"-"`
}

// RegisterServiceSchemas derives all typed event JSON Schemas for serviceSpec
// and registers each one with client using client.SubjectStrategy().
func RegisterServiceSchemas(ctx context.Context, client *Client, serviceSpec *apispec.Service, rawOpenAPIBytes []byte) ([]Registration, error) {
	if client == nil {
		return nil, errors.New("schemareg: client is nil")
	}
	derived, err := asyncapi.DeriveEventSchemas(serviceSpec, rawOpenAPIBytes)
	if err != nil {
		return nil, err
	}
	if len(derived) == 0 {
		return nil, nil
	}

	// Count distinct event types per topic for StrategyAuto subject selection.
	topicTypes := map[string]map[string]bool{}
	for _, ev := range derived {
		if topicTypes[ev.Topic] == nil {
			topicTypes[ev.Topic] = map[string]bool{}
		}
		topicTypes[ev.Topic][ev.EventType] = true
	}

	registrations := make([]Registration, 0, len(derived))
	for _, ev := range derived {
		schemaBytes, err := ev.CompactSchemaJSON()
		if err != nil {
			return nil, fmt.Errorf("schemareg: encode schema for %s: %w", ev.EventType, err)
		}
		subject := SubjectForEvent(client.SubjectStrategy(), ev.Topic, ev.EventType, len(topicTypes[ev.Topic]))
		id, err := client.RegisterJSONSchema(ctx, subject, schemaBytes)
		if err != nil {
			return nil, err
		}
		registrations = append(registrations, Registration{
			Subject:     subject,
			SchemaID:    id,
			Topic:       ev.Topic,
			EventType:   ev.EventType,
			OperationID: ev.OperationID,
			Schema:      schemaBytes,
		})
	}
	return registrations, nil
}
