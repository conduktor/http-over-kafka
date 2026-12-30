package asyncapi

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
)

type avroKind int

const (
	avroString avroKind = iota
	avroBool
	avroLong
	avroDouble
	avroArray
	avroRecord
	avroNullable
)

// AvroType describes a derived Apache Avro type and supports both .avsc JSON
// marshaling and deterministic pure-Go binary Avro encoding/decoding.
type AvroType struct {
	Kind   avroKind
	Elem   *AvroType
	Record *AvroRecordSchema
}

// MarshalJSON renders AvroType according to the Apache Avro 1.11 JSON specification.
func (t *AvroType) MarshalJSON() ([]byte, error) {
	if t == nil {
		return json.Marshal("string")
	}
	switch t.Kind {
	case avroBool:
		return json.Marshal("boolean")
	case avroLong:
		return json.Marshal("long")
	case avroDouble:
		return json.Marshal("double")
	case avroString:
		return json.Marshal("string")
	case avroArray:
		return json.Marshal(struct {
			Type  string    `json:"type"`
			Items *AvroType `json:"items"`
		}{
			Type:  "array",
			Items: t.Elem,
		})
	case avroRecord:
		return json.Marshal(t.Record)
	case avroNullable:
		return json.Marshal([]any{"null", t.Elem})
	default:
		return json.Marshal("string")
	}
}

// AvroField is one field of an AvroRecordSchema.
type AvroField struct {
	Name           string
	OrigName       string
	Doc            string
	Type           *AvroType
	HasNullDefault bool
}

// MarshalJSON serializes AvroField with an explicit `"default": null` whenever
// the field type is a nullable union `["null", T]`.
func (f AvroField) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteString(`{"name":`)
	nb, _ := json.Marshal(f.Name)
	buf.Write(nb)
	if f.Doc != "" {
		buf.WriteString(`,"doc":`)
		db, _ := json.Marshal(f.Doc)
		buf.Write(db)
	}
	buf.WriteString(`,"type":`)
	tb, err := json.Marshal(f.Type)
	if err != nil {
		return nil, err
	}
	buf.Write(tb)
	if f.HasNullDefault {
		buf.WriteString(`,"default":null`)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// AvroRecordSchema is a derived Apache Avro record schema.
type AvroRecordSchema struct {
	Type      string      `json:"type"`
	Name      string      `json:"name"`
	Namespace string      `json:"namespace,omitempty"`
	Doc       string      `json:"doc,omitempty"`
	Fields    []AvroField `json:"fields"`
}

// CompactJSON encodes the AvroRecordSchema as compact single-line .avsc JSON
// suitable for Schema Registry registration.
func (r *AvroRecordSchema) CompactJSON() ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(r); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// DeriveAvroSchema converts a derived event's JSONSchema into an Apache Avro
// record schema (.avsc).
func DeriveAvroSchema(service, eventType string, s *JSONSchema) (*AvroRecordSchema, []byte, error) {
	if s == nil {
		return nil, nil, errors.New("asyncapi: nil payload schema")
	}
	ns := "io.conduktor.hok." + sanitizeNamespace(service)
	name := sanitizeIdent(eventType, true)
	usedNames := map[string]int{name: 1}
	rec := buildAvroRecord(name, ns, s.Description, s, usedNames)
	raw, err := rec.CompactJSON()
	if err != nil {
		return nil, nil, err
	}
	return rec, raw, nil
}

func buildAvroRecord(name, ns, doc string, s *JSONSchema, usedNames map[string]int) *AvroRecordSchema {
	rec := &AvroRecordSchema{
		Type:      "record",
		Name:      name,
		Namespace: ns,
		Doc:       doc,
		Fields:    []AvroField{},
	}
	if s == nil || len(s.Properties) == 0 {
		return rec
	}
	reqSet := map[string]bool{}
	for _, r := range s.Required {
		reqSet[r] = true
	}
	keys := sortedPropertyKeys(s)
	seenFieldNames := map[string]int{}
	for _, origKey := range keys {
		prop := s.Properties[origKey]
		fieldName := uniqueFieldName(sanitizeIdent(origKey, false), seenFieldNames)
		subHint := uniqueRecordName(name+"_"+sanitizeIdent(origKey, true), usedNames)
		ft, nullable := deriveAvroFieldType(prop, subHint, usedNames)
		if !reqSet[origKey] && !nullable {
			nullable = true
		}
		if nullable && ft.Kind != avroNullable {
			ft = &AvroType{Kind: avroNullable, Elem: ft}
		}
		var fdoc string
		if prop != nil {
			fdoc = prop.Description
		}
		rec.Fields = append(rec.Fields, AvroField{
			Name:           fieldName,
			OrigName:       origKey,
			Doc:            fdoc,
			Type:           ft,
			HasNullDefault: ft.Kind == avroNullable,
		})
	}
	return rec
}

func deriveAvroFieldType(s *JSONSchema, recordNameHint string, usedNames map[string]int) (*AvroType, bool) {
	if s == nil {
		return &AvroType{Kind: avroString}, false
	}
	primary, nullable := inspectJSONSchemaType(s)
	switch primary {
	case "boolean":
		return &AvroType{Kind: avroBool}, nullable
	case "integer":
		return &AvroType{Kind: avroLong}, nullable
	case "number":
		return &AvroType{Kind: avroDouble}, nullable
	case "string":
		return &AvroType{Kind: avroString}, nullable
	case "array":
		elem, elemNull := deriveAvroFieldType(s.Items, recordNameHint+"Item", usedNames)
		if elemNull && elem.Kind != avroNullable {
			elem = &AvroType{Kind: avroNullable, Elem: elem}
		}
		return &AvroType{Kind: avroArray, Elem: elem}, nullable
	case "object":
		if len(s.Properties) > 0 {
			sub := buildAvroRecord(recordNameHint, "", s.Description, s, usedNames)
			return &AvroType{Kind: avroRecord, Record: sub}, nullable
		}
		// Free-form JSON object fallback: serialize compact JSON string so any
		// dynamic map/payload encodes losslessly without schema failure.
		return &AvroType{Kind: avroString}, nullable
	case "null":
		return &AvroType{Kind: avroString}, true
	default:
		return &AvroType{Kind: avroString}, nullable
	}
}

// EncodeAvroBinary encodes a JSON event object into Avro binary datum bytes
// matching rec.
func EncodeAvroBinary(rec *AvroRecordSchema, jsonPayload []byte) ([]byte, error) {
	if rec == nil {
		return nil, errors.New("avro: nil record schema")
	}
	val, err := decodeJSONUseNumber(jsonPayload)
	if err != nil {
		return nil, fmt.Errorf("avro: parse JSON payload: %w", err)
	}
	obj, ok := val.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("avro: top-level event value must be a JSON object, got %T", val)
	}
	var buf bytes.Buffer
	if err := encodeAvroRecord(&buf, rec, obj); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeAvroRecord(buf *bytes.Buffer, rec *AvroRecordSchema, obj map[string]any) error {
	for _, f := range rec.Fields {
		v, exists := obj[f.OrigName]
		if !exists {
			v = obj[f.Name]
		}
		if err := encodeAvroValue(buf, f.Type, v, f.Name); err != nil {
			return err
		}
	}
	return nil
}

func encodeAvroValue(buf *bytes.Buffer, t *AvroType, v any, path string) error {
	if t.Kind == avroNullable {
		if v == nil {
			writeZigZagLong(buf, 0)
			return nil
		}
		writeZigZagLong(buf, 1)
		return encodeAvroValue(buf, t.Elem, v, path)
	}
	if v == nil {
		return fmt.Errorf("avro: field %s is non-nullable but value is null", path)
	}
	switch t.Kind {
	case avroBool:
		b, ok := v.(bool)
		if !ok {
			return fmt.Errorf("avro: field %s expects boolean, got %T", path, v)
		}
		if b {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
		return nil
	case avroLong:
		n, err := toInt64(v)
		if err != nil {
			return fmt.Errorf("avro: field %s: %w", path, err)
		}
		writeZigZagLong(buf, n)
		return nil
	case avroDouble:
		f, err := toFloat64(v)
		if err != nil {
			return fmt.Errorf("avro: field %s: %w", path, err)
		}
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(f))
		buf.Write(b[:])
		return nil
	case avroString:
		s, err := toStringOrCompactJSON(v)
		if err != nil {
			return fmt.Errorf("avro: field %s: %w", path, err)
		}
		writeZigZagLong(buf, int64(len(s)))
		buf.WriteString(s)
		return nil
	case avroArray:
		items, ok := v.([]any)
		if !ok {
			return fmt.Errorf("avro: field %s expects array, got %T", path, v)
		}
		if len(items) == 0 {
			buf.WriteByte(0)
			return nil
		}
		writeZigZagLong(buf, int64(len(items)))
		for i, item := range items {
			if err := encodeAvroValue(buf, t.Elem, item, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
		buf.WriteByte(0)
		return nil
	case avroRecord:
		sub, ok := v.(map[string]any)
		if !ok {
			return fmt.Errorf("avro: field %s expects object, got %T", path, v)
		}
		return encodeAvroRecord(buf, t.Record, sub)
	default:
		return fmt.Errorf("avro: unsupported type kind %d at %s", t.Kind, path)
	}
}

// DecodeAvroBinary decodes Avro binary datum bytes back into a map keyed by the
// original JSON field names of rec.
func DecodeAvroBinary(rec *AvroRecordSchema, data []byte) (map[string]any, error) {
	if rec == nil {
		return nil, errors.New("avro: nil record schema")
	}
	r := bytes.NewReader(data)
	out, err := decodeAvroRecord(r, rec)
	if err != nil {
		return nil, err
	}
	if r.Len() != 0 {
		return nil, fmt.Errorf("avro: %d trailing bytes after record", r.Len())
	}
	return out, nil
}

func decodeAvroRecord(r *bytes.Reader, rec *AvroRecordSchema) (map[string]any, error) {
	out := make(map[string]any, len(rec.Fields))
	for _, f := range rec.Fields {
		v, err := decodeAvroValue(r, f.Type)
		if err != nil {
			return nil, fmt.Errorf("field %s: %w", f.Name, err)
		}
		key := f.OrigName
		if key == "" {
			key = f.Name
		}
		out[key] = v
	}
	return out, nil
}

func decodeAvroValue(r *bytes.Reader, t *AvroType) (any, error) {
	switch t.Kind {
	case avroNullable:
		idx, err := readZigZagLong(r)
		if err != nil {
			return nil, err
		}
		switch idx {
		case 0:
			return nil, nil
		case 1:
			return decodeAvroValue(r, t.Elem)
		default:
			return nil, fmt.Errorf("invalid nullable union branch index %d", idx)
		}
	case avroBool:
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		switch b {
		case 0:
			return false, nil
		case 1:
			return true, nil
		default:
			return nil, fmt.Errorf("invalid avro boolean byte 0x%02x", b)
		}
	case avroLong:
		return readZigZagLong(r)
	case avroDouble:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(b[:])), nil
	case avroString:
		n, err := readZigZagLong(r)
		if err != nil {
			return nil, err
		}
		if n < 0 || n > int64(r.Len()) {
			return nil, fmt.Errorf("invalid avro string length %d", n)
		}
		buf := make([]byte, n)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return string(buf), nil
	case avroArray:
		out := []any{}
		for {
			count, err := readZigZagLong(r)
			if err != nil {
				return nil, err
			}
			if count == 0 {
				return out, nil
			}
			if count < 0 {
				count = -count
				// Negative block count indicates a following block byte-size long.
				if _, err := readZigZagLong(r); err != nil {
					return nil, err
				}
			}
			for range count {
				elem, err := decodeAvroValue(r, t.Elem)
				if err != nil {
					return nil, err
				}
				out = append(out, elem)
			}
		}
	case avroRecord:
		return decodeAvroRecord(r, t.Record)
	default:
		return nil, fmt.Errorf("unsupported avro kind %d", t.Kind)
	}
}

// ProtoKind enumerates derived proto3 field kinds.
type ProtoKind int

const (
	ProtoString ProtoKind = iota
	ProtoBool
	ProtoInt64
	ProtoDouble
	ProtoMessage
)

// ProtoField describes one field of a derived proto3 message.
type ProtoField struct {
	Name     string
	OrigName string
	Number   int
	Repeated bool
	Optional bool
	Kind     ProtoKind
	Message  *ProtoMessageSchema
	Doc      string
}

// ProtoMessageSchema describes a derived Protocol Buffers (proto3) message.
type ProtoMessageSchema struct {
	Package string
	Name    string
	Doc     string
	Fields  []ProtoField
	Nested  []*ProtoMessageSchema
}

// RenderProto renders msg as a standalone `syntax = "proto3";` schema document
// where msg is guaranteed to be the first top-level message (message index 0 in
// Confluent Wire Format).
func (m *ProtoMessageSchema) RenderProto() string {
	var b strings.Builder
	b.WriteString("syntax = \"proto3\";\n")
	if m.Package != "" {
		b.WriteString("package ")
		b.WriteString(m.Package)
		b.WriteString(";\n")
	}
	b.WriteByte('\n')
	renderProtoMessage(&b, m, 0)
	return b.String()
}

func renderProtoMessage(b *strings.Builder, m *ProtoMessageSchema, indent int) {
	pad := strings.Repeat("  ", indent)
	if m.Doc != "" {
		for line := range strings.SplitSeq(m.Doc, "\n") {
			b.WriteString(pad)
			b.WriteString("// ")
			b.WriteString(strings.TrimSpace(line))
			b.WriteByte('\n')
		}
	}
	b.WriteString(pad)
	b.WriteString("message ")
	b.WriteString(m.Name)
	b.WriteString(" {\n")
	for _, nested := range m.Nested {
		renderProtoMessage(b, nested, indent+1)
		b.WriteByte('\n')
	}
	for _, f := range m.Fields {
		b.WriteString(pad)
		b.WriteString("  ")
		if f.Repeated {
			b.WriteString("repeated ")
		} else if f.Optional {
			b.WriteString("optional ")
		}
		b.WriteString(protoTypeName(f))
		b.WriteByte(' ')
		b.WriteString(f.Name)
		b.WriteString(" = ")
		b.WriteString(strconv.Itoa(f.Number))
		b.WriteString(";\n")
	}
	b.WriteString(pad)
	b.WriteString("}\n")
}

func protoTypeName(f ProtoField) string {
	switch f.Kind {
	case ProtoBool:
		return "bool"
	case ProtoInt64:
		return "int64"
	case ProtoDouble:
		return "double"
	case ProtoMessage:
		return f.Message.Name
	default:
		return "string"
	}
}

// DeriveProtoSchema converts a derived event's JSONSchema into a Protocol
// Buffers (proto3) message schema and its `.proto` text representation.
func DeriveProtoSchema(service, eventType string, s *JSONSchema) (*ProtoMessageSchema, string, error) {
	if s == nil {
		return nil, "", errors.New("asyncapi: nil payload schema")
	}
	pkg := "io.conduktor.hok." + sanitizeNamespace(service)
	name := sanitizeIdent(eventType, true)
	usedNames := map[string]int{name: 1}
	msg := buildProtoMessage(name, pkg, s.Description, s, usedNames)
	return msg, msg.RenderProto(), nil
}

func buildProtoMessage(name, pkg, doc string, s *JSONSchema, usedNames map[string]int) *ProtoMessageSchema {
	msg := &ProtoMessageSchema{
		Package: pkg,
		Name:    name,
		Doc:     doc,
	}
	if s == nil || len(s.Properties) == 0 {
		return msg
	}
	reqSet := map[string]bool{}
	for _, r := range s.Required {
		reqSet[r] = true
	}
	keys := sortedPropertyKeys(s)
	seenFieldNames := map[string]int{}
	for idx, origKey := range keys {
		prop := s.Properties[origKey]
		fieldName := uniqueFieldName(toSnakeIdent(origKey), seenFieldNames)
		primary, nullable := inspectJSONSchemaType(prop)
		isOptional := nullable || !reqSet[origKey]

		pf := ProtoField{
			Name:     fieldName,
			OrigName: origKey,
			Number:   idx + 1,
		}
		if prop != nil {
			pf.Doc = prop.Description
		}

		if primary == "array" {
			pf.Repeated = true
			itemSchema := &JSONSchema{Type: "string"}
			if prop != nil && prop.Items != nil {
				itemSchema = prop.Items
			}
			itemPrimary, _ := inspectJSONSchemaType(itemSchema)
			populateProtoKind(&pf, itemPrimary, itemSchema, name+"_"+sanitizeIdent(origKey, true)+"Item", msg, usedNames)
		} else {
			populateProtoKind(&pf, primary, prop, name+"_"+sanitizeIdent(origKey, true), msg, usedNames)
			if isOptional && pf.Kind != ProtoMessage {
				pf.Optional = true
			}
		}
		msg.Fields = append(msg.Fields, pf)
	}
	return msg
}

func populateProtoKind(pf *ProtoField, primary string, prop *JSONSchema, subNameHint string, parent *ProtoMessageSchema, usedNames map[string]int) {
	switch primary {
	case "boolean":
		pf.Kind = ProtoBool
	case "integer":
		pf.Kind = ProtoInt64
	case "number":
		pf.Kind = ProtoDouble
	case "object":
		if prop != nil && len(prop.Properties) > 0 {
			subName := uniqueRecordName(subNameHint, usedNames)
			sub := buildProtoMessage(subName, "", prop.Description, prop, usedNames)
			parent.Nested = append(parent.Nested, sub)
			pf.Kind = ProtoMessage
			pf.Message = sub
			return
		}
		pf.Kind = ProtoString
	default:
		pf.Kind = ProtoString
	}
}

const (
	protoWireVarint  = 0
	protoWireFixed64 = 1
	protoWireBytes   = 2
)

// EncodeProtoBinary encodes a JSON event object into canonical Protocol Buffers
// (proto3) binary wire format matching msg.
func EncodeProtoBinary(msg *ProtoMessageSchema, jsonPayload []byte) ([]byte, error) {
	if msg == nil {
		return nil, errors.New("protobuf: nil message schema")
	}
	val, err := decodeJSONUseNumber(jsonPayload)
	if err != nil {
		return nil, fmt.Errorf("protobuf: parse JSON payload: %w", err)
	}
	obj, ok := val.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("protobuf: top-level event value must be a JSON object, got %T", val)
	}
	return encodeProtoMessage(msg, obj)
}

func encodeProtoMessage(msg *ProtoMessageSchema, obj map[string]any) ([]byte, error) {
	var buf bytes.Buffer
	for _, f := range msg.Fields {
		v, exists := obj[f.OrigName]
		if !exists {
			v, exists = obj[f.Name]
		}
		if !exists || v == nil {
			continue
		}
		if f.Repeated {
			items, ok := v.([]any)
			if !ok {
				return nil, fmt.Errorf("protobuf: field %s expects array, got %T", f.Name, v)
			}
			if err := encodeProtoRepeated(&buf, f, items); err != nil {
				return nil, err
			}
			continue
		}
		if err := encodeProtoSingular(&buf, f, v); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

func encodeProtoRepeated(buf *bytes.Buffer, f ProtoField, items []any) error {
	if len(items) == 0 {
		return nil
	}
	switch f.Kind {
	case ProtoBool:
		var packed bytes.Buffer
		for i, item := range items {
			b, ok := item.(bool)
			if !ok {
				return fmt.Errorf("protobuf: %s[%d] expects boolean, got %T", f.Name, i, item)
			}
			if b {
				packed.WriteByte(1)
			} else {
				packed.WriteByte(0)
			}
		}
		writeProtoTag(buf, f.Number, protoWireBytes)
		writeLen(buf, packed.Len())
		buf.Write(packed.Bytes())
		return nil
	case ProtoInt64:
		var packed bytes.Buffer
		for i, item := range items {
			n, err := toInt64(item)
			if err != nil {
				return fmt.Errorf("protobuf: %s[%d]: %w", f.Name, i, err)
			}
			writeUvarint(&packed, uint64(n)) //nolint:gosec // G115: proto3 int64 wire encoding uses 64-bit two's complement varint
		}
		writeProtoTag(buf, f.Number, protoWireBytes)
		writeLen(buf, packed.Len())
		buf.Write(packed.Bytes())
		return nil
	case ProtoDouble:
		var packed bytes.Buffer
		for i, item := range items {
			d, err := toFloat64(item)
			if err != nil {
				return fmt.Errorf("protobuf: %s[%d]: %w", f.Name, i, err)
			}
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], math.Float64bits(d))
			packed.Write(b[:])
		}
		writeProtoTag(buf, f.Number, protoWireBytes)
		writeLen(buf, packed.Len())
		buf.Write(packed.Bytes())
		return nil
	default:
		for _, item := range items {
			if err := encodeProtoSingularAlways(buf, f, item); err != nil {
				return err
			}
		}
		return nil
	}
}

func encodeProtoSingular(buf *bytes.Buffer, f ProtoField, v any) error {
	// Non-optional proto3 singular scalars omit default zero values; optional
	// scalars always emit when present (non-nil) so explicit 0/false/"" survive!
	if !f.Optional {
		switch f.Kind {
		case ProtoBool:
			if b, ok := v.(bool); ok && !b {
				return nil
			}
		case ProtoInt64:
			if n, err := toInt64(v); err == nil && n == 0 {
				return nil
			}
		case ProtoDouble:
			if d, err := toFloat64(v); err == nil && d == 0 && !math.Signbit(d) {
				return nil
			}
		case ProtoString:
			if s, ok := v.(string); ok && s == "" {
				return nil
			}
		case ProtoMessage:
		}
	}
	return encodeProtoSingularAlways(buf, f, v)
}

func encodeProtoSingularAlways(buf *bytes.Buffer, f ProtoField, v any) error {
	switch f.Kind {
	case ProtoBool:
		b, ok := v.(bool)
		if !ok {
			return fmt.Errorf("protobuf: field %s expects boolean, got %T", f.Name, v)
		}
		writeProtoTag(buf, f.Number, protoWireVarint)
		if b {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
		return nil
	case ProtoInt64:
		n, err := toInt64(v)
		if err != nil {
			return fmt.Errorf("protobuf: field %s: %w", f.Name, err)
		}
		writeProtoTag(buf, f.Number, protoWireVarint)
		writeUvarint(buf, uint64(n)) //nolint:gosec // G115: proto3 int64 wire encoding uses 64-bit two's complement varint
		return nil
	case ProtoDouble:
		d, err := toFloat64(v)
		if err != nil {
			return fmt.Errorf("protobuf: field %s: %w", f.Name, err)
		}
		writeProtoTag(buf, f.Number, protoWireFixed64)
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(d))
		buf.Write(b[:])
		return nil
	case ProtoString:
		s, err := toStringOrCompactJSON(v)
		if err != nil {
			return fmt.Errorf("protobuf: field %s: %w", f.Name, err)
		}
		writeProtoTag(buf, f.Number, protoWireBytes)
		writeUvarint(buf, uint64(len(s)))
		buf.WriteString(s)
		return nil
	case ProtoMessage:
		sub, ok := v.(map[string]any)
		if !ok {
			return fmt.Errorf("protobuf: field %s expects object, got %T", f.Name, v)
		}
		subBytes, err := encodeProtoMessage(f.Message, sub)
		if err != nil {
			return err
		}
		writeProtoTag(buf, f.Number, protoWireBytes)
		writeUvarint(buf, uint64(len(subBytes)))
		buf.Write(subBytes)
		return nil
	default:
		return fmt.Errorf("protobuf: unsupported field kind %d", f.Kind)
	}
}

// DecodeProtoBinary decodes Protocol Buffers (proto3) wire bytes back into a
// map keyed by msg's original JSON field names.
func DecodeProtoBinary(msg *ProtoMessageSchema, data []byte) (map[string]any, error) {
	if msg == nil {
		return nil, errors.New("protobuf: nil message schema")
	}
	byNum := make(map[int]ProtoField, len(msg.Fields))
	out := make(map[string]any, len(msg.Fields))
	for _, f := range msg.Fields {
		byNum[f.Number] = f
		key := f.OrigName
		if key == "" {
			key = f.Name
		}
		switch {
		case f.Repeated:
			out[key] = []any{}
		case f.Optional || f.Kind == ProtoMessage:
			out[key] = nil
		default:
			switch f.Kind {
			case ProtoBool:
				out[key] = false
			case ProtoInt64:
				out[key] = int64(0)
			case ProtoDouble:
				out[key] = float64(0)
			default:
				out[key] = ""
			}
		}
	}

	r := bytes.NewReader(data)
	for r.Len() > 0 {
		tag, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, fmt.Errorf("protobuf: read tag: %w", err)
		}
		fieldNum := int(tag >> 3)
		wireType := int(tag & 0x07)
		f, known := byNum[fieldNum]
		if !known {
			if err := skipProtoField(r, wireType); err != nil {
				return nil, err
			}
			continue
		}
		key := f.OrigName
		if key == "" {
			key = f.Name
		}
		if f.Repeated && wireType == protoWireBytes && (f.Kind == ProtoBool || f.Kind == ProtoInt64 || f.Kind == ProtoDouble) {
			raw, err := readProtoBytes(r)
			if err != nil {
				return nil, err
			}
			pr := bytes.NewReader(raw)
			arr := out[key].([]any)
			for pr.Len() > 0 {
				val, err := readProtoScalar(pr, f.Kind)
				if err != nil {
					return nil, err
				}
				arr = append(arr, val)
			}
			out[key] = arr
			continue
		}
		val, err := readProtoSingleField(r, f, wireType)
		if err != nil {
			return nil, fmt.Errorf("protobuf: field %s: %w", f.Name, err)
		}
		if f.Repeated {
			out[key] = append(out[key].([]any), val)
		} else {
			out[key] = val
		}
	}
	return out, nil
}

func readProtoSingleField(r *bytes.Reader, f ProtoField, wireType int) (any, error) {
	switch f.Kind {
	case ProtoBool, ProtoInt64:
		if wireType != protoWireVarint {
			return nil, fmt.Errorf("unexpected wire type %d", wireType)
		}
		return readProtoScalar(r, f.Kind)
	case ProtoDouble:
		if wireType != protoWireFixed64 {
			return nil, fmt.Errorf("unexpected wire type %d", wireType)
		}
		return readProtoScalar(r, f.Kind)
	case ProtoString:
		if wireType != protoWireBytes {
			return nil, fmt.Errorf("unexpected wire type %d", wireType)
		}
		b, err := readProtoBytes(r)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	case ProtoMessage:
		if wireType != protoWireBytes {
			return nil, fmt.Errorf("unexpected wire type %d", wireType)
		}
		b, err := readProtoBytes(r)
		if err != nil {
			return nil, err
		}
		return DecodeProtoBinary(f.Message, b)
	default:
		return nil, fmt.Errorf("unsupported kind %d", f.Kind)
	}
}

func readProtoScalar(r *bytes.Reader, kind ProtoKind) (any, error) {
	switch kind {
	case ProtoBool:
		u, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		return u != 0, nil
	case ProtoInt64:
		u, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		return int64(u), nil //nolint:gosec // G115: two's complement int64 decoding
	case ProtoDouble:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(b[:])), nil
	default:
		return nil, fmt.Errorf("unsupported scalar kind %d", kind)
	}
}

func readProtoBytes(r *bytes.Reader) ([]byte, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	rem := r.Len()
	if rem < 0 || n > uint64(rem) {
		return nil, fmt.Errorf("length %d exceeds remaining %d bytes", n, rem)
	}
	b := make([]byte, n)
	_, err = io.ReadFull(r, b)
	return b, err
}

func skipProtoField(r *bytes.Reader, wireType int) error {
	switch wireType {
	case protoWireVarint:
		_, err := binary.ReadUvarint(r)
		return err
	case protoWireFixed64:
		_, err := r.Seek(8, io.SeekCurrent)
		return err
	case protoWireBytes:
		_, err := readProtoBytes(r)
		return err
	case 5: // fixed32
		_, err := r.Seek(4, io.SeekCurrent)
		return err
	default:
		return fmt.Errorf("protobuf: unknown wire type %d", wireType)
	}
}

func writeProtoTag(buf *bytes.Buffer, fieldNum, wireType int) {
	writeUvarint(buf, uint64(fieldNum<<3)|uint64(wireType)) //nolint:gosec // G115: positive fieldNum and 3-bit wireType
}

func writeUvarint(buf *bytes.Buffer, u uint64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], u)
	buf.Write(tmp[:n])
}

func writeLen(buf *bytes.Buffer, n int) {
	if n <= 0 {
		buf.WriteByte(0)
		return
	}
	writeUvarint(buf, uint64(n))
}

func writeZigZagLong(buf *bytes.Buffer, n int64) {
	u := uint64(n<<1) ^ uint64(n>>63) //nolint:gosec // G115: standard Avro 64-bit zigzag encoding
	writeUvarint(buf, u)
}

func readZigZagLong(r *bytes.Reader) (int64, error) {
	u, err := binary.ReadUvarint(r)
	if err != nil {
		return 0, err
	}
	return int64(u>>1) ^ -int64(u&1), nil
}

func decodeJSONUseNumber(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

func toInt64(v any) (int64, error) {
	switch x := v.(type) {
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n, nil
		}
		f, err := x.Float64()
		if err != nil || f != math.Trunc(f) {
			return 0, fmt.Errorf("expected integer, got %q", x.String())
		}
		return int64(f), nil
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	case float64:
		if x != math.Trunc(x) {
			return 0, fmt.Errorf("expected integer, got %v", x)
		}
		return int64(x), nil
	default:
		return 0, fmt.Errorf("expected integer, got %T", v)
	}
}

func toFloat64(v any) (float64, error) {
	switch x := v.(type) {
	case json.Number:
		return x.Float64()
	case float64:
		return x, nil
	case int64:
		return float64(x), nil
	case int:
		return float64(x), nil
	default:
		return 0, fmt.Errorf("expected number, got %T", v)
	}
}

func toStringOrCompactJSON(v any) (string, error) {
	if s, ok := v.(string); ok {
		return s, nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "", err
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}

func sortedPropertyKeys(s *JSONSchema) []string {
	keys := make([]string, 0, len(s.Properties))
	for k := range s.Properties {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func inspectJSONSchemaType(s *JSONSchema) (string, bool) {
	if s == nil {
		return "string", false
	}
	var nullable bool
	var primary string
	switch t := s.Type.(type) {
	case string:
		if t == "null" {
			nullable = true
		} else {
			primary = t
		}
	case []string:
		for _, item := range t {
			if item == "null" {
				nullable = true
			} else if primary == "" {
				primary = item
			}
		}
	case []any:
		for _, raw := range t {
			if str, ok := raw.(string); ok {
				if str == "null" {
					nullable = true
				} else if primary == "" {
					primary = str
				}
			}
		}
	}
	if primary == "" {
		unions := append([]*JSONSchema{}, s.AnyOf...)
		unions = append(unions, s.OneOf...)
		var nonNull []*JSONSchema
		for _, branch := range unions {
			bp, bn := inspectJSONSchemaType(branch)
			if bp == "null" || (bp == "" && bn) {
				nullable = true
			} else {
				if bn {
					nullable = true
				}
				nonNull = append(nonNull, branch)
			}
		}
		if len(nonNull) == 1 {
			bp, _ := inspectJSONSchemaType(nonNull[0])
			primary = bp
		}
	}
	if primary == "" && len(s.Properties) > 0 {
		primary = "object"
	}
	if primary == "" && s.Items != nil {
		primary = "array"
	}
	if primary == "" {
		primary = "string"
	}
	return primary, nullable
}

func sanitizeNamespace(service string) string {
	var parts []string
	for p := range strings.SplitSeq(strings.ToLower(service), "-") {
		clean := sanitizeIdent(p, false)
		if clean != "" {
			parts = append(parts, clean)
		}
	}
	if len(parts) == 0 {
		return "service"
	}
	return strings.Join(parts, "_")
}

func sanitizeIdent(raw string, pascal bool) string {
	var tokens []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() > 0 {
			tokens = append(tokens, cur.String())
			cur.Reset()
		}
	}
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			cur.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	if len(tokens) == 0 {
		return "Field"
	}
	var out strings.Builder
	for i, tok := range tokens {
		switch {
		case pascal || i > 0:
			out.WriteString(strings.ToUpper(tok[:1]) + tok[1:])
		default:
			out.WriteString(tok)
		}
	}
	res := out.String()
	if res[0] >= '0' && res[0] <= '9' {
		res = "_" + res
	}
	return res
}

func toSnakeIdent(raw string) string {
	var b strings.Builder
	var prevLowerOrDigit bool
	for _, r := range raw {
		switch {
		case r >= 'A' && r <= 'Z':
			if prevLowerOrDigit && b.Len() > 0 {
				b.WriteByte('_')
			}
			b.WriteRune(r + ('a' - 'A'))
			prevLowerOrDigit = false
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			prevLowerOrDigit = true
		default:
			if b.Len() > 0 && !strings.HasSuffix(b.String(), "_") {
				b.WriteByte('_')
			}
			prevLowerOrDigit = false
		}
	}
	res := strings.Trim(b.String(), "_")
	if res == "" {
		return "field"
	}
	if res[0] >= '0' && res[0] <= '9' {
		res = "_" + res
	}
	return res
}

func uniqueFieldName(base string, seen map[string]int) string {
	seen[base]++
	if seen[base] == 1 {
		return base
	}
	return fmt.Sprintf("%s_%d", base, seen[base])
}

func uniqueRecordName(base string, used map[string]int) string {
	used[base]++
	if used[base] == 1 {
		return base
	}
	return fmt.Sprintf("%s_%d", base, used[base])
}
