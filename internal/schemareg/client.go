// Package schemareg registers derived event schemas (JSON Schema, Apache Avro,
// and Protocol Buffers) with Confluent Schema Registry and Conduktor Schema
// Registry Proxy endpoints, and frames Confluent Wire Format payloads.
package schemareg

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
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
	EnvWireFormat      = "HOK_SCHEMA_REGISTRY_WIRE_FORMAT"

	SchemaTypeJSON     = "JSON"
	SchemaTypeAvro     = "AVRO"
	SchemaTypeProtobuf = "PROTOBUF"

	ConfluentMagicByte = byte(0x00)

	schemaRegistryMediaType = "application/vnd.schemaregistry.v1+json"
)

// WireFormat controls how Schema Registry IDs are attached to derived Kafka records.
type WireFormat string

const (
	// WireFormatAuto (default) uses WireFormatConfluent (0x00 + 4-byte schemaId)
	// for Avro and Protobuf binary payloads, and WireFormatHeader (pure JSON
	// payload + ce_dataschema / hok-schema-id headers) for JSON payloads.
	WireFormatAuto WireFormat = "auto"
	// WireFormatNone emits raw unframed payloads without Schema Registry framing.
	WireFormatNone WireFormat = "none"
	// WireFormatHeader keeps raw payloads and attaches schema identity in
	// CloudEvents ce_dataschema and hok-schema-id headers.
	WireFormatHeader WireFormat = "header"
	// WireFormatConfluent prefixes every record value with Confluent Wire Format
	// (0x00 + 4-byte big-endian schemaId [+ 0x00 message index 0 for Protobuf]).
	WireFormatConfluent WireFormat = "confluent"
)

// ParseWireFormat parses a WireFormat string ("auto", "none", "header", "confluent").
func ParseWireFormat(s string) (WireFormat, error) {
	switch WireFormat(strings.ToLower(strings.TrimSpace(s))) {
	case "", WireFormatAuto:
		return WireFormatAuto, nil
	case WireFormatNone:
		return WireFormatNone, nil
	case WireFormatHeader:
		return WireFormatHeader, nil
	case WireFormatConfluent:
		return WireFormatConfluent, nil
	default:
		return "", fmt.Errorf("schemareg: unknown wire format %q (want auto, none, header, or confluent)", s)
	}
}

// WireFormatFromEnv reads HOK_SCHEMA_REGISTRY_WIRE_FORMAT (defaulting to WireFormatAuto).
func WireFormatFromEnv() (WireFormat, error) {
	return ParseWireFormat(os.Getenv(EnvWireFormat))
}

// FrameConfluentWire prefixes payload with Confluent Wire Format:
//   - JSON / AVRO:     [0x00][4-byte big-endian schemaID][payload]
//   - PROTOBUF:        [0x00][4-byte big-endian schemaID][0x00 (msg index 0)][payload]
func FrameConfluentWire(schemaID int, schemaType string, payload []byte) ([]byte, error) {
	if schemaID <= 0 {
		return nil, fmt.Errorf("schemareg: confluent wire format requires positive schema ID, got %d", schemaID)
	}
	isProto := strings.EqualFold(schemaType, SchemaTypeProtobuf)
	extra := 5
	if isProto {
		extra = 6
	}
	out := make([]byte, extra+len(payload))
	out[0] = ConfluentMagicByte
	binary.BigEndian.PutUint32(out[1:5], uint32(schemaID)) //nolint:gosec // G115: schemaID > 0 validated above
	if isProto {
		// Confluent Protobuf wire format optimization: array length 0 (0x00)
		// represents message index [0] (first top-level message in .proto).
		out[5] = 0x00
	}
	copy(out[extra:], payload)
	return out, nil
}

// ParseConfluentWire strips and returns the Confluent Wire Format schema ID
// and unframed payload bytes for JSON, AVRO, or PROTOBUF records.
func ParseConfluentWire(schemaType string, framed []byte) (schemaID int, payload []byte, err error) {
	if len(framed) < 5 {
		return 0, nil, errors.New("schemareg: record shorter than 5-byte Confluent wire header")
	}
	if framed[0] != ConfluentMagicByte {
		return 0, nil, fmt.Errorf("schemareg: expected magic byte 0x00, got 0x%02x", framed[0])
	}
	id := int(binary.BigEndian.Uint32(framed[1:5]))
	rest := framed[5:]
	if strings.EqualFold(schemaType, SchemaTypeProtobuf) {
		r := bytes.NewReader(rest)
		uLen, rerr := binary.ReadUvarint(r)
		if rerr != nil {
			return 0, nil, fmt.Errorf("schemareg: read protobuf message-index count: %w", rerr)
		}
		arrLen := int64(uLen>>1) ^ -int64(uLen&1)
		if arrLen < 0 || arrLen > 64 {
			return 0, nil, fmt.Errorf("schemareg: invalid protobuf message-index length %d", arrLen)
		}
		for range arrLen {
			if _, rerr := binary.ReadUvarint(r); rerr != nil {
				return 0, nil, fmt.Errorf("schemareg: read protobuf message index: %w", rerr)
			}
		}
		consumed := len(rest) - r.Len()
		rest = rest[consumed:]
	}
	return id, rest, nil
}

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
	WireFormat      WireFormat
	HTTPClient      *http.Client
}

// ConfigFromEnv builds a Config from HOK_SCHEMA_REGISTRY_* environment variables.
func ConfigFromEnv() (Config, error) {
	strategy, err := ParseSubjectStrategy(os.Getenv(EnvSubjectStrategy))
	if err != nil {
		return Config{}, err
	}
	wf, err := WireFormatFromEnv()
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
		WireFormat:      wf,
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
	baseURL    string
	user       string
	pass       string
	bearer     string
	strategy   SubjectStrategy
	wireFormat WireFormat
	http       *http.Client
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
	wf, err := ParseWireFormat(string(cfg.WireFormat))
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
		baseURL:    strings.TrimRight(rawURL, "/"),
		user:       cfg.Username,
		pass:       cfg.Password,
		bearer:     cfg.BearerToken,
		strategy:   strategy,
		wireFormat: wf,
		http:       hc,
	}, nil
}

// BaseURL returns the normalized Schema Registry base URL without trailing slash.
func (c *Client) BaseURL() string { return c.baseURL }

// SubjectStrategy returns the client's configured subject naming strategy.
func (c *Client) SubjectStrategy() SubjectStrategy { return c.strategy }

// WireFormat returns the client's configured wire framing mode.
func (c *Client) WireFormat() WireFormat { return c.wireFormat }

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
	SchemaType string `json:"schemaType,omitempty"`
	Schema     string `json:"schema"`
}

type registerResponse struct {
	ID int `json:"id"`
}

// RegisterJSONSchema registers a JSON Schema string under subject via
// POST /subjects/{subject}/versions and returns the assigned global schema ID.
func (c *Client) RegisterJSONSchema(ctx context.Context, subject string, schemaJSON []byte) (int, error) {
	return c.RegisterSchema(ctx, subject, SchemaTypeJSON, string(schemaJSON))
}

// RegisterSchema registers a JSON, AVRO, or PROTOBUF schema under subject via
// POST /subjects/{subject}/versions and returns the assigned global schema ID.
func (c *Client) RegisterSchema(ctx context.Context, subject, schemaType, schemaText string) (int, error) {
	if strings.TrimSpace(subject) == "" {
		return 0, errors.New("schemareg: subject is required")
	}
	if strings.TrimSpace(schemaText) == "" {
		return 0, errors.New("schemareg: schema text is empty")
	}
	st := strings.ToUpper(strings.TrimSpace(schemaType))
	if st == "" {
		st = SchemaTypeJSON
	}
	switch st {
	case SchemaTypeJSON, SchemaTypeAvro:
		var compact bytes.Buffer
		if err := json.Compact(&compact, []byte(schemaText)); err != nil {
			return 0, fmt.Errorf("schemareg: invalid %s schema JSON for %q: %w", st, subject, err)
		}
		schemaText = compact.String()
	case SchemaTypeProtobuf:
		// .proto text is transmitted verbatim.
	default:
		return 0, fmt.Errorf("schemareg: unsupported schemaType %q (want JSON, AVRO, or PROTOBUF)", schemaType)
	}

	reqBody := registerRequest{Schema: schemaText}
	// Confluent Schema Registry defaults to AVRO when schemaType is omitted, and
	// also accepts explicit "AVRO", "JSON", and "PROTOBUF".
	reqBody.SchemaType = st

	payload, err := json.Marshal(reqBody)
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

// Registration records one derived event schema registered with a Schema Registry.
type Registration struct {
	Subject     string              `json:"subject"`
	SchemaID    int                 `json:"schemaId"`
	SchemaType  string              `json:"schemaType"`
	Format      apispec.EventFormat `json:"format"`
	Topic       string              `json:"topic"`
	EventType   string              `json:"eventType"`
	OperationID string              `json:"operationId"`
	Schema      []byte              `json:"-"`
}

// SchemaTypeForFormat maps an OpenAPI EventFormat to Confluent Schema Registry's schemaType.
func SchemaTypeForFormat(f apispec.EventFormat) string {
	switch f {
	case apispec.EventFormatAvro:
		return SchemaTypeAvro
	case apispec.EventFormatProtobuf:
		return SchemaTypeProtobuf
	default:
		return SchemaTypeJSON
	}
}

// RegisterServiceSchemas derives all typed event schemas for serviceSpec using
// each event's configured format (json, avro, or protobuf) and registers them
// with client using client.SubjectStrategy().
func RegisterServiceSchemas(ctx context.Context, client *Client, serviceSpec *apispec.Service, rawOpenAPIBytes []byte) ([]Registration, error) {
	return RegisterServiceSchemasWithFormat(ctx, client, serviceSpec, rawOpenAPIBytes, "")
}

// RegisterServiceSchemasWithFormat behaves like RegisterServiceSchemas, overriding
// each event's format when formatOverride is non-empty.
func RegisterServiceSchemasWithFormat(
	ctx context.Context,
	client *Client,
	serviceSpec *apispec.Service,
	rawOpenAPIBytes []byte,
	formatOverride apispec.EventFormat,
) ([]Registration, error) {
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

	topicTypes := map[string]map[string]bool{}
	for _, ev := range derived {
		if topicTypes[ev.Topic] == nil {
			topicTypes[ev.Topic] = map[string]bool{}
		}
		topicTypes[ev.Topic][ev.EventType] = true
	}

	registrations := make([]Registration, 0, len(derived))
	for _, ev := range derived {
		fmtChoice := ev.Format
		if formatOverride != "" {
			fmtChoice = formatOverride
		}
		if fmtChoice == "" {
			fmtChoice = apispec.EventFormatJSON
		}
		schemaType := SchemaTypeForFormat(fmtChoice)
		var schemaBytes []byte
		switch fmtChoice {
		case apispec.EventFormatAvro:
			_, raw, aerr := ev.AvroSchema()
			if aerr != nil {
				return nil, fmt.Errorf("schemareg: derive avro schema for %s: %w", ev.EventType, aerr)
			}
			schemaBytes = raw
		case apispec.EventFormatProtobuf:
			_, protoText, perr := ev.ProtoSchema()
			if perr != nil {
				return nil, fmt.Errorf("schemareg: derive protobuf schema for %s: %w", ev.EventType, perr)
			}
			schemaBytes = []byte(protoText)
		default:
			raw, jerr := ev.CompactSchemaJSON()
			if jerr != nil {
				return nil, fmt.Errorf("schemareg: encode json schema for %s: %w", ev.EventType, jerr)
			}
			schemaBytes = raw
		}

		subject := SubjectForEvent(client.SubjectStrategy(), ev.Topic, ev.EventType, len(topicTypes[ev.Topic]))
		id, err := client.RegisterSchema(ctx, subject, schemaType, string(schemaBytes))
		if err != nil {
			return nil, err
		}
		registrations = append(registrations, Registration{
			Subject:     subject,
			SchemaID:    id,
			SchemaType:  schemaType,
			Format:      fmtChoice,
			Topic:       ev.Topic,
			EventType:   ev.EventType,
			OperationID: ev.OperationID,
			Schema:      schemaBytes,
		})
	}
	return registrations, nil
}
