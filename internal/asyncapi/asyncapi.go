package asyncapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/suggest"
	"gopkg.in/yaml.v3"
)

const AsyncAPIVersion = "3.0.0"

// ServiceInput pairs a service name with its raw OpenAPI 3.0 YAML or JSON bytes.
type ServiceInput struct {
	// Service is the service identifier (e.g. "orders"). When empty, it is
	// inferred from Filename or the OpenAPI info.title.
	Service  string
	Filename string
	Raw      []byte
}

// Document is an AsyncAPI 3.0.0 specification describing the domain events
// derived by http-over-kafka.
type Document struct {
	AsyncAPI           string                `json:"asyncapi" yaml:"asyncapi"`
	Info               Info                  `json:"info" yaml:"info"`
	DefaultContentType string                `json:"defaultContentType,omitempty" yaml:"defaultContentType,omitempty"`
	Channels           map[string]*Channel   `json:"channels" yaml:"channels"`
	Operations         map[string]*Operation `json:"operations" yaml:"operations"`
	Components         Components            `json:"components" yaml:"components"`
}

// Info holds AsyncAPI metadata.
type Info struct {
	Title       string `json:"title" yaml:"title"`
	Version     string `json:"version" yaml:"version"`
	Description string `json:"description,omitempty" yaml:"description,omitempty"`
}

// Ref is a JSON Reference object (`$ref`).
type Ref struct {
	Ref string `json:"$ref" yaml:"$ref"`
}

// Channel is an AsyncAPI 3.0 channel mapped to a Kafka topic.
type Channel struct {
	Address     string          `json:"address" yaml:"address"`
	Description string          `json:"description,omitempty" yaml:"description,omitempty"`
	Messages    map[string]*Ref `json:"messages" yaml:"messages"`
}

// Operation is an AsyncAPI 3.0 operation (e.g. sendOrderCreated).
type Operation struct {
	Action      string `json:"action" yaml:"action"`
	Summary     string `json:"summary,omitempty" yaml:"summary,omitempty"`
	Description string `json:"description,omitempty" yaml:"description,omitempty"`
	Channel     Ref    `json:"channel" yaml:"channel"`
	Messages    []Ref  `json:"messages,omitempty" yaml:"messages,omitempty"`
}

// Components holds reusable AsyncAPI 3.0 messages and JSON Schemas.
type Components struct {
	Messages map[string]*Message    `json:"messages" yaml:"messages"`
	Schemas  map[string]*JSONSchema `json:"schemas" yaml:"schemas"`
}

// Message describes one CloudEvents 1.0 Kafka binary-mode domain event message.
type Message struct {
	Name        string           `json:"name" yaml:"name"`
	Title       string           `json:"title,omitempty" yaml:"title,omitempty"`
	Summary     string           `json:"summary,omitempty" yaml:"summary,omitempty"`
	ContentType string           `json:"contentType,omitempty" yaml:"contentType,omitempty"`
	Headers     *JSONSchema      `json:"headers,omitempty" yaml:"headers,omitempty"`
	Payload     Ref              `json:"payload" yaml:"payload"`
	Bindings    *MessageBindings `json:"bindings,omitempty" yaml:"bindings,omitempty"`
}

// MessageBindings holds protocol-specific message bindings.
type MessageBindings struct {
	Kafka *KafkaMessageBinding `json:"kafka,omitempty" yaml:"kafka,omitempty"`
}

// KafkaMessageBinding describes the Kafka record key schema.
type KafkaMessageBinding struct {
	Key            *JSONSchema `json:"key,omitempty" yaml:"key,omitempty"`
	BindingVersion string      `json:"bindingVersion,omitempty" yaml:"bindingVersion,omitempty"`
}

// MarshalYAML encodes the AsyncAPI 3.0.0 document as 2-space indented YAML.
func (d *Document) MarshalYAML() ([]byte, error) {
	type plain Document
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode((*plain)(d)); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// MarshalJSON encodes the AsyncAPI 3.0.0 document as indented JSON.
func (d *Document) MarshalJSON() ([]byte, error) {
	type plain Document
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode((*plain)(d)); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Generate validates one or more OpenAPI service specifications and produces an
// AsyncAPI 3.0.0 specification for all declared x-conduktor-event mappings.
func Generate(inputs ...ServiceInput) (*Document, error) {
	if len(inputs) == 0 {
		return nil, errors.New("asyncapi: at least one OpenAPI specification is required")
	}

	var (
		serviceNames []string
		firstTitle   string
		firstVersion string
		allEvents    []DerivedEvent
	)

	for _, in := range inputs {
		if len(in.Raw) == 0 {
			return nil, errors.New("asyncapi: empty OpenAPI specification")
		}
		service := in.Service
		if service == "" {
			service = suggest.InferServiceName(in.Filename, in.Raw)
		}
		svc, err := apispec.Load(service, in.Raw)
		if err != nil {
			return nil, err
		}
		oapiDoc, err := loadOpenAPI(in.Raw)
		if err != nil {
			return nil, fmt.Errorf("asyncapi: %s: %w", service, err)
		}
		if oapiDoc.Info != nil {
			if firstTitle == "" {
				firstTitle = oapiDoc.Info.Title
			}
			if firstVersion == "" {
				firstVersion = oapiDoc.Info.Version
			}
		}
		derived, err := deriveFromDoc(svc, oapiDoc)
		if err != nil {
			return nil, err
		}
		serviceNames = append(serviceNames, service)
		allEvents = append(allEvents, derived...)
	}

	if firstVersion == "" {
		firstVersion = "1.0.0"
	}
	info := Info{
		Title:       "HTTP-over-Kafka Derived Events",
		Version:     firstVersion,
		Description: fmt.Sprintf("Domain events derived from HTTP results for services: %s.", strings.Join(serviceNames, ", ")),
	}
	if len(inputs) == 1 && firstTitle != "" {
		info.Title = firstTitle + " Events"
		info.Description = fmt.Sprintf("Domain events derived by http-over-kafka for service %s.", serviceNames[0])
	}

	doc := &Document{
		AsyncAPI:           AsyncAPIVersion,
		Info:               info,
		DefaultContentType: "application/json",
		Channels:           map[string]*Channel{},
		Operations:         map[string]*Operation{},
		Components: Components{
			Messages: map[string]*Message{},
			Schemas: map[string]*JSONSchema{
				"CloudEventsHeaders": baseCloudEventsHeadersSchema(),
			},
		},
	}

	// Count event type names across services so collisions are disambiguated cleanly.
	typeCounts := map[string]int{}
	for _, ev := range allEvents {
		typeCounts[ev.EventType]++
	}

	for _, ev := range allEvents {
		compKey := ev.EventType
		if typeCounts[ev.EventType] > 1 {
			compKey = pascalPrefix(ev.Service) + ev.EventType
			if _, exists := doc.Components.Messages[compKey]; exists {
				compKey = compKey + "_" + ev.OperationID
			}
		}

		ch, ok := doc.Channels[ev.Topic]
		if !ok {
			ch = &Channel{
				Address:     ev.Topic,
				Description: fmt.Sprintf("Kafka topic carrying derived domain events (%s).", ev.Topic),
				Messages:    map[string]*Ref{},
			}
			doc.Channels[ev.Topic] = ch
		}
		ch.Messages[compKey] = &Ref{Ref: "#/components/messages/" + escapeJSONPointer(compKey)}

		opName := "send" + compKey
		if _, exists := doc.Operations[opName]; exists {
			opName = opName + "_" + ev.OperationID
		}
		doc.Operations[opName] = &Operation{
			Action:      "send",
			Summary:     fmt.Sprintf("Emit %s from %s.%s (%s %s on %d)", ev.EventType, ev.Service, ev.OperationID, ev.Method, ev.PathTemplate, ev.On),
			Description: fmt.Sprintf("Derived only from an authenticated Result of %s %s with HTTP status %d.", ev.Method, ev.PathTemplate, ev.On),
			Channel:     Ref{Ref: "#/channels/" + escapeJSONPointer(ev.Topic)},
			Messages: []Ref{
				{Ref: "#/channels/" + escapeJSONPointer(ev.Topic) + "/messages/" + escapeJSONPointer(compKey)},
			},
		}

		doc.Components.Schemas[compKey] = cloneWithoutRootMeta(ev.PayloadSchema)
		doc.Components.Messages[compKey] = &Message{
			Name:        ev.EventType,
			Title:       ev.EventType,
			Summary:     fmt.Sprintf("%s derived from %s.%s (%s %s -> %d)", ev.EventType, ev.Service, ev.OperationID, ev.Method, ev.PathTemplate, ev.On),
			ContentType: "application/json",
			Headers:     eventCloudEventsHeadersSchema(ev),
			Payload:     Ref{Ref: "#/components/schemas/" + escapeJSONPointer(compKey)},
			Bindings: &MessageBindings{
				Kafka: &KafkaMessageBinding{
					Key:            cloneWithoutRootMeta(ev.KeySchema),
					BindingVersion: "0.5.0",
				},
			},
		}
	}

	return doc, nil
}

func baseCloudEventsHeadersSchema() *JSONSchema {
	return &JSONSchema{
		Title:       "CloudEventsKafkaHeaders",
		Description: "CloudEvents 1.0 Kafka protocol binding headers (binary content mode).",
		Type:        "object",
		Required:    []string{"ce_specversion", "ce_id", "ce_source", "ce_type", "ce_time"},
		Properties: map[string]*JSONSchema{
			"ce_specversion": {
				Type:        "string",
				Const:       "1.0",
				Description: "CloudEvents specification version.",
			},
			"ce_id": {
				Type:        "string",
				Description: "Command requestId (ULID); at most one event is emitted per command.",
			},
			"ce_source": {
				Type:        "string",
				Description: "Canonical operation URI (/services/<service>/operations/<operationId>).",
			},
			"ce_type": {
				Type:        "string",
				Description: "Domain event type declared in x-conduktor-event.type.",
			},
			"ce_time": {
				Type:        "string",
				Format:      "date-time",
				Description: "Result completion timestamp in RFC 3339 UTC.",
			},
			"ce_traceparent": {
				Type:        "string",
				Description: "Optional W3C Trace Context traceparent propagated from the HTTP command.",
			},
			"content-type": {
				Type:        "string",
				Const:       "application/json",
				Description: "Event payload media type.",
			},
		},
	}
}

func eventCloudEventsHeadersSchema(ev DerivedEvent) *JSONSchema {
	s := baseCloudEventsHeadersSchema()
	s.Properties["ce_type"] = &JSONSchema{
		Type:        "string",
		Const:       ev.EventType,
		Description: "Domain event type declared in x-conduktor-event.type.",
	}
	s.Properties["ce_source"] = &JSONSchema{
		Type:        "string",
		Const:       ev.CloudEventSource,
		Description: "Canonical operation URI producing this event.",
	}
	return s
}

func escapeJSONPointer(token string) string {
	token = strings.ReplaceAll(token, "~", "~0")
	return strings.ReplaceAll(token, "/", "~1")
}

func pascalPrefix(service string) string {
	var b strings.Builder
	for part := range strings.SplitSeq(service, "-") {
		if part == "" {
			continue
		}
		b.WriteString(strings.ToUpper(part[:1]) + part[1:])
	}
	return b.String()
}
