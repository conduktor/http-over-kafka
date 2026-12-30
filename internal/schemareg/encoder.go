package schemareg

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/conduktor/http-over-kafka/internal/apispec"
	"github.com/conduktor/http-over-kafka/internal/asyncapi"
	"github.com/conduktor/http-over-kafka/internal/events"
)

const (
	ContentTypeJSON     = "application/json"
	ContentTypeAvro     = "application/vnd.apache.avro+binary"
	ContentTypeProtobuf = "application/x-protobuf"

	HeaderCEDataschema = "ce_dataschema"
	HeaderSchemaID     = "hok-schema-id"
	HeaderSchemaFormat = "hok-schema-format"
)

type opBinding struct {
	format      apispec.EventFormat
	schemaType  string
	schemaID    int
	dataSchema  string
	wireFormat  WireFormat
	avroRecord  *asyncapi.AvroRecordSchema
	protoSchema *asyncapi.ProtoMessageSchema
}

// BuildPayloadEncoder compiles an immutable events.PayloadEncoder for all
// x-conduktor-event mappings in svc. When regs / registryBaseURL are provided,
// it attaches Schema Registry metadata and frames Confluent Wire Format
// payloads according to wireFormat. Even without a Schema Registry, operations
// configured with format: avro or format: protobuf are encoded into binary
// Avro or Protobuf payloads.
func BuildPayloadEncoder(
	svc *apispec.Service,
	rawOpenAPI []byte,
	regs []Registration,
	registryBaseURL string,
	wireFormat WireFormat,
) (events.PayloadEncoder, error) {
	if svc == nil || len(rawOpenAPI) == 0 {
		return nil, nil
	}
	wf, err := ParseWireFormat(string(wireFormat))
	if err != nil {
		return nil, err
	}

	needsCompile := len(regs) > 0
	if !needsCompile {
		for _, op := range svc.Operations() {
			if op.Event != nil && op.Event.Format != "" && op.Event.Format != apispec.EventFormatJSON {
				needsCompile = true
				break
			}
		}
	}
	if !needsCompile {
		return nil, nil
	}

	derived, err := asyncapi.DeriveEventSchemas(svc, rawOpenAPI)
	if err != nil {
		return nil, err
	}
	regByOp := make(map[string]Registration, len(regs))
	for _, r := range regs {
		regByOp[r.OperationID] = r
	}

	baseURL := strings.TrimRight(strings.TrimSpace(registryBaseURL), "/")
	bindings := make(map[string]*opBinding, len(derived))

	for _, dev := range derived {
		fmtChoice := dev.Format
		if reg, ok := regByOp[dev.OperationID]; ok && reg.Format != "" {
			fmtChoice = reg.Format
		}
		if fmtChoice == "" {
			fmtChoice = apispec.EventFormatJSON
		}
		b := &opBinding{
			format:     fmtChoice,
			schemaType: SchemaTypeForFormat(fmtChoice),
			wireFormat: wf,
		}
		if reg, ok := regByOp[dev.OperationID]; ok && reg.SchemaID > 0 {
			b.schemaID = reg.SchemaID
			if baseURL != "" {
				b.dataSchema = baseURL + "/schemas/ids/" + strconv.Itoa(reg.SchemaID)
			}
		}
		switch fmtChoice {
		case apispec.EventFormatJSON:
		case apispec.EventFormatAvro:
			rec, _, aerr := dev.AvroSchema()
			if aerr != nil {
				return nil, fmt.Errorf("schemareg: compile avro encoder for %s: %w", dev.OperationID, aerr)
			}
			b.avroRecord = rec
		case apispec.EventFormatProtobuf:
			msg, _, perr := dev.ProtoSchema()
			if perr != nil {
				return nil, fmt.Errorf("schemareg: compile protobuf encoder for %s: %w", dev.OperationID, perr)
			}
			b.protoSchema = msg
		}
		bindings[dev.OperationID] = b
	}

	return func(operationID string, ev *events.Event) error {
		b, ok := bindings[operationID]
		if !ok || ev == nil {
			return nil
		}
		payload := ev.Value
		var err error
		switch b.format {
		case apispec.EventFormatAvro:
			payload, err = asyncapi.EncodeAvroBinary(b.avroRecord, ev.Value)
			if err != nil {
				return err
			}
			ev.ContentType = ContentTypeAvro
		case apispec.EventFormatProtobuf:
			payload, err = asyncapi.EncodeProtoBinary(b.protoSchema, ev.Value)
			if err != nil {
				return err
			}
			ev.ContentType = ContentTypeProtobuf
		default:
			ev.ContentType = ContentTypeJSON
		}

		effectiveWF := b.wireFormat
		if effectiveWF == WireFormatAuto {
			if b.format == apispec.EventFormatAvro || b.format == apispec.EventFormatProtobuf {
				effectiveWF = WireFormatConfluent
			} else {
				effectiveWF = WireFormatHeader
			}
		}

		if b.schemaID > 0 && effectiveWF == WireFormatConfluent {
			payload, err = FrameConfluentWire(b.schemaID, b.schemaType, payload)
			if err != nil {
				return err
			}
		}
		ev.Value = payload

		if b.schemaID > 0 && effectiveWF != WireFormatNone {
			if ev.Headers == nil {
				ev.Headers = make(map[string]string, 3)
			}
			ev.Headers[HeaderSchemaID] = strconv.Itoa(b.schemaID)
			ev.Headers[HeaderSchemaFormat] = string(b.format)
			if b.dataSchema != "" {
				ev.Headers[HeaderCEDataschema] = b.dataSchema
			}
		} else if b.format != apispec.EventFormatJSON {
			if ev.Headers == nil {
				ev.Headers = make(map[string]string, 1)
			}
			ev.Headers[HeaderSchemaFormat] = string(b.format)
		}
		return nil
	}, nil
}
