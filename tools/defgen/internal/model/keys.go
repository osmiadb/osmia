package model

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"io/fs"
	"strings"
	"unicode"

	"google.golang.org/protobuf/reflect/protoregistry"
)

const classCatalog = "catalog"

// KeyEncoding classifies the binary encoding of one part of a KV key.
type KeyEncoding int

const (
	// EncUint encodes an unsigned integer or typed ID.
	EncUint KeyEncoding = iota + 1
	// EncUint16 encodes a fixed 2-byte big-endian unsigned integer.
	EncUint16
	// EncUUID encodes a fixed 16-byte non-zero UUID ID.
	EncUUID
	// EncString encodes a string.
	EncString
	// EncTenant encodes a mandatory tenant ID.
	EncTenant
	// EncTableTenant encodes an optional table tenant ID.
	EncTableTenant
	// EncOpaque marks parts not described by the key definition list.
	EncOpaque
)

// String returns the definition string for the encoding.
func (e KeyEncoding) String() string {
	switch e {
	case EncUint:
		return "uint"
	case EncUint16:
		return "uint16"
	case EncUUID:
		return "uuid"
	case EncString:
		return "string"
	case EncTenant:
		return "tenant"
	case EncTableTenant:
		return "table_tenant"
	case EncOpaque:
		return "opaque"
	}
	return ""
}

func parseKeyEncoding(s string) (KeyEncoding, bool) {
	switch s {
	case "uint":
		return EncUint, true
	case "uint16":
		return EncUint16, true
	case "uuid":
		return EncUUID, true
	case "string":
		return EncString, true
	case "tenant":
		return EncTenant, true
	case "table_tenant":
		return EncTableTenant, true
	case "opaque":
		return EncOpaque, true
	}
	return 0, false
}

// KeyUintType identifies the domain integer type of an EncUint key part.
type KeyUintType int

const (
	// KeyUint64 is a raw uint64 (for example, an hour count since Unix epoch).
	KeyUint64 KeyUintType = iota + 1
	// KeyObjectID is an object ID.
	KeyObjectID
	// KeyTenantTypeID is a tenant type ID encoded as 8 fixed big-endian bytes.
	KeyTenantTypeID
	// KeyIndexID is an index ID.
	KeyIndexID
	// KeyConstraintID is a constraint ID.
	KeyConstraintID
	// KeyColumnID is a column ID.
	KeyColumnID
	// KeyRowID is a row ID.
	KeyRowID
	// KeyChunkID is a chunk ID.
	KeyChunkID
)

var keyUintTypes = map[string]KeyUintType{
	"table ID":       KeyObjectID,
	"object ID":      KeyObjectID,
	"namespace ID":   KeyObjectID,
	"consumer ID":    KeyObjectID,
	"token ID":       KeyObjectID,
	"issuer ID":      KeyObjectID,
	"stream ID":      KeyObjectID,
	"event ID":       KeyObjectID,
	"schedule ID":    KeyObjectID,
	"tenant type ID": KeyTenantTypeID,
	"index ID":       KeyIndexID,
	"constraint ID":  KeyConstraintID,
	"column ID":      KeyColumnID,
	"row ID":         KeyRowID,
	"chunk ID":       KeyChunkID,
	"emit hour":      KeyUint64,
	"retire hour":    KeyUint64,
}

func keyUintTypeOf(name string) (KeyUintType, bool) {
	t, ok := keyUintTypes[strings.Join(partWords(name), " ")]
	return t, ok
}

var keyUint16Names = map[string]bool{
	"bucket ID": true,
}

func isKeyUint16Name(name string) bool {
	return keyUint16Names[strings.Join(partWords(name), " ")]
}

// KeyUUIDType identifies the domain UUID type of an EncUUID key part.
type KeyUUIDType int

const (
	// KeyUUIDJobID is a non-zero 16-byte job ID.
	KeyUUIDJobID KeyUUIDType = iota + 1
)

var keyUUIDTypes = map[string]KeyUUIDType{
	"job ID": KeyUUIDJobID,
}

func keyUUIDTypeOf(name string) (KeyUUIDType, bool) {
	t, ok := keyUUIDTypes[strings.Join(partWords(name), " ")]
	return t, ok
}

// KeyStringType identifies the domain string type of an EncString key part.
type KeyStringType int

const (
	// KeyStringRaw is a plain string part (for example an object name).
	KeyStringRaw KeyStringType = iota
	// KeyStringShardID is a shard ID string part.
	KeyStringShardID
)

var keyStringTypes = map[string]KeyStringType{
	"shard ID": KeyStringShardID,
}

func keyStringTypeOf(name string) KeyStringType {
	return keyStringTypes[strings.Join(partWords(name), " ")]
}

// KeyPart is one validated part of a key kind.
type KeyPart struct {
	name       string
	encoding   KeyEncoding
	uintType   KeyUintType
	uuidType   KeyUUIDType
	stringType KeyStringType
	param      string
	text       string
}

// Encoding returns the encoding of the part.
func (p KeyPart) Encoding() KeyEncoding { return p.encoding }

// UintType returns the domain integer type for EncUint parts, or 0 otherwise.
func (p KeyPart) UintType() KeyUintType { return p.uintType }

// UUIDType returns the domain UUID type for EncUUID parts, or 0 otherwise.
func (p KeyPart) UUIDType() KeyUUIDType { return p.uuidType }

// StringType returns the domain string type for EncString parts.
func (p KeyPart) StringType() KeyStringType { return p.stringType }

// Param returns the Go parameter name of the part.
func (p KeyPart) Param() string { return p.param }

// Text returns the human-readable part name without parenthetical notes.
func (p KeyPart) Text() string { return p.text }

// KeyKind is one validated kind of KV Store key.
type KeyKind struct {
	name    string
	ident   string
	tag     []byte
	end     []byte
	parts   []KeyPart
	catalog bool
}

// Name returns the kind name.
func (k KeyKind) Name() string { return k.name }

// Ident returns the generated Go identifier of the kind.
func (k KeyKind) Ident() string { return k.ident }

// Tag returns a copy of the binary tag prefix.
func (k KeyKind) Tag() []byte { return bytes.Clone(k.tag) }

// End returns a copy of the exclusive upper bound key for the tag.
func (k KeyKind) End() []byte { return bytes.Clone(k.end) }

// Catalog reports whether keys of this kind belong to the catalog.
func (k KeyKind) Catalog() bool { return k.catalog }

// Parts returns a copy of all parts of the key kind.
func (k KeyKind) Parts() []KeyPart {
	out := make([]KeyPart, len(k.parts))
	copy(out, k.parts)
	return out
}

// Typed returns the parts before the first EncOpaque part.
func (k KeyKind) Typed() []KeyPart {
	for i, p := range k.parts {
		if p.encoding == EncOpaque {
			out := make([]KeyPart, i)
			copy(out, k.parts[:i])
			return out
		}
	}
	return k.Parts()
}

// Whole reports whether the typed parts describe the entire key.
func (k KeyKind) Whole() bool { return len(k.Typed()) == len(k.parts) }

// TenantIndex returns the index of the tenant part in Typed and true, or
// (0, false) when the key kind has no tenant part.
func (k KeyKind) TenantIndex() (int, bool) {
	for i, p := range k.Typed() {
		if p.encoding == EncTenant || p.encoding == EncTableTenant {
			return i, true
		}
	}
	return 0, false
}

// KeyList is the validated list of KV key kinds.
type KeyList struct {
	path  string
	kinds []KeyKind
}

// Path returns the slash-separated path of defs/keys.txtpb.
func (l KeyList) Path() string { return l.path }

// Kinds returns a copy of the validated key kinds in list order.
func (l KeyList) Kinds() []KeyKind {
	out := make([]KeyKind, len(l.kinds))
	for i, k := range l.kinds {
		k.tag = bytes.Clone(k.tag)
		k.end = bytes.Clone(k.end)
		k.parts = k.Parts()
		out[i] = k
	}
	return out
}

func readKeys(root fs.FS, p string, files *protoregistry.Files) (*KeyList, SourceDoc, error) {
	l, doc, err := readGenericList(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	kl := &KeyList{path: p}
	names := make([]string, len(l.items))
	for i, item := range l.items {
		names[i] = item[0].(StringValue).val
		tag, err := hex.DecodeString(l.Value(item, "tag").(StringValue).val)
		if err != nil {
			return nil, SourceDoc{}, fmt.Errorf("%s: item %d: %w", p, i+1, err)
		}
		kk := KeyKind{
			name:    names[i],
			ident:   GoName(names[i]),
			tag:     tag,
			end:     TagEnd(tag),
			catalog: ShortName(l.Value(item, "class").(EnumValue).val) == classCatalog,
		}
		encodings := l.Value(item, "encodings").(StringsValue).Vals()
		for j, part := range l.Value(item, "parts").(StringsValue).Vals() {
			enc, _ := parseKeyEncoding(encodings[j])
			var uintType KeyUintType
			if enc == EncUint {
				uintType, _ = keyUintTypeOf(part)
			}
			var uuidType KeyUUIDType
			if enc == EncUUID {
				uuidType, _ = keyUUIDTypeOf(part)
			}
			var stringType KeyStringType
			if enc == EncString {
				stringType = keyStringTypeOf(part)
			}
			kk.parts = append(kk.parts, KeyPart{
				name:       part,
				encoding:   enc,
				uintType:   uintType,
				uuidType:   uuidType,
				stringType: stringType,
				param:      partParam(part, enc),
				text:       strings.Join(partWords(part), " "),
			})
		}
		kl.kinds = append(kl.kinds, kk)
	}
	idents := map[string]string{
		"Kind":   "the type Kind",
		"KindOf": "the function KindOf",
		"Kinds":  "the function Kinds",
	}
	for _, id := range DefaultTokenNames().Reserved() {
		idents[id] = "the Go code of the list"
	}
	if err := checkItemNames(p, names, idents); err != nil {
		return nil, SourceDoc{}, err
	}
	return kl, doc, nil
}

func checkKeys(l *GenericList) error {
	tags := make([][]byte, len(l.items))
	for i, item := range l.items {
		name := item[0].(StringValue).val
		s := l.Value(item, "tag").(StringValue).val
		tag, err := hex.DecodeString(s)
		if err != nil || len(tag) == 0 || s != strings.ToLower(s) {
			return fmt.Errorf("%s: item %d: the tag %q must be two lowercase hexadecimal digits for each byte, with at least one byte", l.path, i+1, s)
		}
		tags[i] = tag
		if TagEnd(tags[i]) == nil {
			return fmt.Errorf("%s: item %d: the tag %s has only the byte ff, so a scan of the kind %q has no upper bound; give the tag a byte other than ff", l.path, i+1, s, name)
		}
		for _, field := range []string{"value", "description"} {
			if l.Value(item, field).(StringValue).val == "" {
				return fmt.Errorf("%s: item %d: the field %s is empty", l.path, i+1, field)
			}
		}
		if err := checkKeyParts(l, i, item); err != nil {
			return err
		}
		for j := range i {
			if bytes.HasPrefix(tags[i], tags[j]) || bytes.HasPrefix(tags[j], tags[i]) {
				return fmt.Errorf("%s: item %d: the kind %q has the tag %s, and the kind %q of item %d has the tag %s; one tag begins the other, so the two kinds can have the same key", l.path, i+1, name, s, l.items[j][0].(StringValue).val, j+1, l.Value(l.items[j], "tag").(StringValue).val)
			}
		}
	}
	return nil
}

func checkKeyParts(l *GenericList, i int, item []FieldValue) error {
	kindName := item[0].(StringValue).val
	parts := l.Value(item, "parts").(StringsValue).Vals()
	encodings := l.Value(item, "encodings").(StringsValue).Vals()
	if len(parts) != len(encodings) {
		return fmt.Errorf("%s: item %d: the kind %q has %d parts and %d encodings; give each part one encoding", l.path, i+1, kindName, len(parts), len(encodings))
	}
	opaque, tenants := false, 0
	names := map[string]bool{}
	for j, rawEnc := range encodings {
		enc, ok := parseKeyEncoding(rawEnc)
		if !ok {
			return fmt.Errorf("%s: item %d: the part %q of the kind %q has the encoding %q, which is none of %s, %s, %s, %s, %s, %s, and %s", l.path, i+1, parts[j], kindName, rawEnc, EncUint, EncUint16, EncUUID, EncString, EncTenant, EncTableTenant, EncOpaque)
		}
		switch enc {
		case EncOpaque:
			opaque = true
			continue
		case EncTenant, EncTableTenant:
			tenants++
		case EncUint, EncUint16, EncUUID, EncString:
		}
		if opaque {
			return fmt.Errorf("%s: item %d: the part %q of the kind %q comes after a part with the encoding %s; put the parts with that encoding last", l.path, i+1, parts[j], kindName, EncOpaque)
		}
		if _, ok := keyUintTypeOf(parts[j]); enc == EncUint && !ok {
			return fmt.Errorf("%s: item %d: the part %q of the kind %q has the encoding %s, and its name gives no Go type; name an ID of a kind that the generator knows, or add the name to the generator", l.path, i+1, parts[j], kindName, EncUint)
		}
		if enc == EncUint16 && !isKeyUint16Name(parts[j]) {
			return fmt.Errorf("%s: item %d: the part %q of the kind %q has the encoding %s, and its name gives no Go type; name a field that the generator knows, or add the name to the generator", l.path, i+1, parts[j], kindName, EncUint16)
		}
		if _, ok := keyUUIDTypeOf(parts[j]); enc == EncUUID && !ok {
			return fmt.Errorf("%s: item %d: the part %q of the kind %q has the encoding %s, and its name gives no Go type; name a UUID ID of a kind that the generator knows, or add the name to the generator", l.path, i+1, parts[j], kindName, EncUUID)
		}
		name := partParam(parts[j], enc)
		if name == "" || names[name] {
			return fmt.Errorf("%s: item %d: the part %q of the kind %q gives the Go name %q, which is empty or the name of another part of the kind", l.path, i+1, parts[j], kindName, name)
		}
		names[name] = true
	}
	if tenants > 1 {
		return fmt.Errorf("%s: item %d: the kind %q has %d tenant IDs; a key has one tenant ID at most", l.path, i+1, kindName, tenants)
	}
	return nil
}

// TagEnd returns the first key after every key beginning with tag, or nil when
// tag contains only 0xff bytes.
func TagEnd(tag []byte) []byte {
	for i := len(tag) - 1; i >= 0; i-- {
		if tag[i] != 0xff {
			end := bytes.Clone(tag[:i+1])
			end[i]++
			return end
		}
	}
	return nil
}

func partWords(name string) []string {
	if i := strings.IndexByte(name, '('); i >= 0 {
		name = name[:i]
	}
	return strings.FieldsFunc(name, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
}

func partParam(name string, enc KeyEncoding) string {
	if enc == EncTenant || enc == EncTableTenant {
		return "tenant"
	}
	var b strings.Builder
	for i, w := range partWords(name) {
		switch {
		case i == 0:
			b.WriteString(strings.ToLower(w))
		case w == strings.ToUpper(w):
			b.WriteString(w)
		default:
			b.WriteString(strings.ToUpper(w[:1]) + w[1:])
		}
	}
	return b.String()
}
