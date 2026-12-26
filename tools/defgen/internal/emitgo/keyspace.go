package emitgo

import (
	"bytes"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/tools/defgen/internal/model"
)

const (
	keyspaceDir    = "internal/format/keyspace"
	keyspaceImport = "github.com/osmiadb/osmia/" + keyspaceDir

	sharedKeys   = "keyspace"
	tableKeys    = "tablekey"
	streamKeys   = "streamkey"
	consumerKeys = "consumerkey"
	outboxKeys   = "outboxkey"
)

var keyPackageOrder = []string{sharedKeys, tableKeys, streamKeys, consumerKeys, outboxKeys}

var keyPackages = map[string]string{
	"table_row":          tableKeys,
	"index_entry":        tableKeys,
	"unique_entry":       tableKeys,
	"auto_increment":     tableKeys,
	"idempotency_key":    sharedKeys,
	"job":                sharedKeys,
	"statement_stats":    sharedKeys,
	"descriptor":         sharedKeys,
	"name":               sharedKeys,
	"id_counter":         sharedKeys,
	"consumer_state":     consumerKeys,
	"role":               sharedKeys,
	"grant":              sharedKeys,
	"token":              sharedKeys,
	"issuer":             sharedKeys,
	"token_hash":         sharedKeys,
	"cluster_state":      sharedKeys,
	"stream_end":         streamKeys,
	"columnar_part":      tableKeys,
	"columnar_watermark": tableKeys,
	"shard_map":          sharedKeys,
	"row_id_counter":     tableKeys,
	"row_id_map":         tableKeys,
	"columnar_mark":      tableKeys,
	"stream_event":       streamKeys,
	"stream_meta":        streamKeys,
	"schedule_state":     streamKeys,
	"tenant_fence":       sharedKeys,
	"outbox_meta":        outboxKeys,
	"outbox_payload":     outboxKeys,
	"inbox_dedup":        outboxKeys,
	"retired_dedup":      outboxKeys,
	"control_state":      sharedKeys,
	"database_id":        sharedKeys,
	"tenant_stats":       sharedKeys,
	"completed_event":    consumerKeys,
	"job_progress":       sharedKeys,
	"tenant_job":         sharedKeys,
	"table_job_lease":    sharedKeys,
	"active_dml_job":     sharedKeys,
	"job_data":           sharedKeys,
}

func checkKeyPackagesFor(k model.KeyList, packages map[string]string) error {
	names := map[string]bool{}
	for _, kk := range k.Kinds() {
		names[kk.Name()] = true
		if _, ok := packages[kk.Name()]; !ok {
			return fmt.Errorf("%s: the kind %s has no package of codecs in tools/defgen", k.Path(), kk.Name())
		}
	}
	for _, name := range slices.Sorted(maps.Keys(packages)) {
		if !names[name] {
			return fmt.Errorf("%s: tools/defgen gives a package of codecs to the kind %s, which the list does not have", k.Path(), name)
		}
	}
	return nil
}

func keyPackageDir(pkg string) string {
	if pkg == sharedKeys {
		return keyspaceDir
	}
	return path.Join(keyspaceDir, pkg)
}

type codecPkg struct {
	name string
	q    string
}

func uintGoType(t model.KeyUintType) string {
	switch t {
	case model.KeyUint64:
		return "uint64"
	case model.KeyObjectID:
		return "ids.ObjectID"
	case model.KeyTenantTypeID:
		return "ids.TenantTypeID"
	case model.KeyIndexID:
		return "ids.IndexID"
	case model.KeyConstraintID:
		return "ids.ConstraintID"
	case model.KeyColumnID:
		return "ids.ColumnID"
	case model.KeyRowID:
		return "ids.RowID"
	case model.KeyChunkID:
		return "ids.ChunkID"
	default:
		panic(fmt.Sprintf("unexpected model.KeyUintType %d", t))
	}
}

func uuidGoType(t model.KeyUUIDType) string {
	switch t {
	case model.KeyUUIDJobID:
		return "ids.JobID"
	default:
		panic(fmt.Sprintf("unexpected model.KeyUUIDType %d", t))
	}
}

func uuidConstructor(t model.KeyUUIDType) string {
	switch t {
	case model.KeyUUIDJobID:
		return "ids.JobIDFromBytes"
	default:
		panic(fmt.Sprintf("unexpected model.KeyUUIDType %d", t))
	}
}

func (c codecPkg) partType(p model.KeyPart) string {
	switch p.Encoding() {
	case model.EncUint:
		return uintGoType(p.UintType())
	case model.EncUint16:
		return "uint16"
	case model.EncUUID:
		return uuidGoType(p.UUIDType())
	case model.EncString:
		if p.StringType() == model.KeyStringShardID {
			return "ids.ShardID"
		}
		return "string"
	case model.EncTenant, model.EncTableTenant:
		return c.q + "Tenant"
	case model.EncOpaque:
		panic("opaque key part has no Go parameter type")
	default:
		panic(fmt.Sprintf("unexpected model.KeyEncoding %d", p.Encoding()))
	}
}

func (c codecPkg) params(parts []model.KeyPart) string {
	out := make([]string, len(parts))
	for i, p := range parts {
		out[i] = p.Param() + " " + c.partType(p)
	}
	return strings.Join(out, ", ")
}

func appendPart(b *bytes.Buffer, kind string, p model.KeyPart, fail string) {
	switch p.Encoding() {
	case model.EncUint:
		var appender string
		switch p.UintType() {
		case model.KeyUint64:
			appender = "AppendUint"
		case model.KeyTenantTypeID:
			appender = "AppendTenantTypeID"
		case model.KeyObjectID, model.KeyIndexID, model.KeyConstraintID, model.KeyColumnID, model.KeyRowID, model.KeyChunkID:
			appender = "AppendID"
		default:
			panic(fmt.Sprintf("unexpected model.KeyUintType %d", p.UintType()))
		}
		fmt.Fprintf(b, "\tkey = keyenc.%s(key, %s)\n", appender, p.Param())
	case model.EncUint16:
		fmt.Fprintf(b, "\tkey = keyenc.AppendUint16(key, %s)\n", p.Param())
	case model.EncUUID:
		fmt.Fprintf(b, "\tkey = keyenc.AppendBytes16(key, %s.Bytes())\n", p.Param())
	case model.EncString:
		appender := "AppendString"
		if p.StringType() == model.KeyStringShardID {
			appender = "AppendShardID"
		}
		fmt.Fprintf(b, "\tkey = keyenc.%s(key, %s)\n", appender, p.Param())
	case model.EncTenant:
		fmt.Fprintf(b, "\tkey, err := keyenc.AppendTenant(key, tenant)\n\tif err != nil {\n\t\treturn %s, fmt.Errorf(\"encode a key of the kind %s: %%w\", err)\n\t}\n", fail, kind)
	case model.EncTableTenant:
		fmt.Fprintf(b, "\tkey, err := keyenc.AppendTableTenant(key, tenant)\n\tif err != nil {\n\t\treturn %s, fmt.Errorf(\"encode a key of the kind %s: %%w\", err)\n\t}\n", fail, kind)
	case model.EncOpaque:
		panic("opaque key part cannot be appended")
	}
}

func emitKeyspaceCodecs(k model.KeyList) (map[string][]byte, error) {
	return emitKeyspaceCodecsFor(k, keyPackages)
}

func emitKeyspaceCodecsFor(k model.KeyList, packages map[string]string) (map[string][]byte, error) {
	if err := checkKeyPackagesFor(k, packages); err != nil {
		return nil, err
	}
	kinds := k.Kinds()
	out := map[string][]byte{}
	for _, name := range keyPackageOrder {
		c := codecPkg{name: name, q: "keyspace."}
		if name == sharedKeys {
			c.q = ""
		}
		var b bytes.Buffer
		fmt.Fprintf(&b, "// Code generated by tools/defgen from %s. DO NOT EDIT.\n\n", k.Path())
		fmt.Fprintf(&b, "package %s\n\nimport (\n\t\"fmt\"\n\n\t\"github.com/osmiadb/osmia/internal/format/ids\"\n\t\"github.com/osmiadb/osmia/internal/gen/defs/keys\"\n\t\"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc\"\n", name)
		if c.q != "" {
			fmt.Fprintf(&b, "\t%q\n", keyspaceImport)
		}
		b.WriteString(")\n\n// used keeps the imports in use when no kind needs one of them.\nvar (\n\t_ = fmt.Errorf\n\t_ ids.ObjectID\n")
		if c.q != "" {
			b.WriteString("\t_ keyspace.Span\n")
		}
		b.WriteString(")\n\n")
		for _, kk := range kinds {
			if packages[kk.Name()] == name {
				c.kindCodec(&b, kk)
			}
		}
		if name == sharedKeys {
			writeKeyGroups(&b, kinds)
		}
		if name == tableKeys {
			writeTableKinds(&b, kinds, packages)
		}
		src, err := formatGo(k.Path(), b.Bytes())
		if err != nil {
			return nil, err
		}
		out[path.Join(keyPackageDir(name), "zz_generated.go")] = src
	}
	return out, nil
}

func (c codecPkg) kindCodec(b *bytes.Buffer, kk model.KeyKind) {
	name, typed := kk.Ident(), kk.Typed()
	tenant, hasTenant := kk.TenantIndex()
	suffix, what := "Key", "the key"
	if !kk.Whole() {
		suffix, what = "Prefix", "the bytes at the start of each key"
	}
	of := ""
	if len(typed) > 0 {
		texts := make([]string, len(typed))
		for i, p := range typed {
			texts[i] = "the " + p.Text()
		}
		of = "\n// with " + strings.Join(texts, ", ")
	}

	ret, fail, end := "[]byte", "", "\treturn key\n"
	q := c.q
	if hasTenant {
		ret, fail, end = "([]byte, error)", "nil", "\treturn key, nil\n"
	}
	fmt.Fprintf(b, "// %s%s returns %s of the kind %s%s.\n", name, suffix, what, kk.Name(), of)
	if hasTenant && typed[tenant].Encoding() == model.EncTableTenant {
		b.WriteString("// The key has a tenant ID only when tenant has one: NoTenant is for a table\n// without a tenant column.\n")
	}
	if hasTenant {
		b.WriteString("// It fails when the tenant type ID is not valid, or when the tenant ID has\n// the byte that ends a tenant ID in a key.\n")
	}
	fmt.Fprintf(b, "func %s%s(%s) %s {\n\tkey := keys.%s.Tag()\n", name, suffix, c.params(typed), ret, name)
	for _, p := range typed {
		appendPart(b, kk.Name(), p, fail)
	}
	b.WriteString(end + "}\n\n")

	if len(typed) > 0 {
		c.decoder(b, kk, suffix)
	}

	if hasTenant {
		before := typed[:tenant]
		args := c.params(before)
		if args != "" {
			args += ", "
		}
		fmt.Fprintf(b, "// %sSpan returns the range of the keys of the kind %s in the\n// scope: the keys of one tenant, the keys with no tenant ID, the keys of a\n// tenant type in a half-open bucket range, or, for AllTenants, the keys of every tenant. It fails when\n// the tenant ID has the byte that ends a tenant ID in a key, or when a\n// bucket range is not valid.\n", name, kk.Name())
		fmt.Fprintf(b, "func %sSpan(%sscope %sScope) (%sSpan, error) {\n\tkey := keys.%s.Tag()\n", name, args, q, q, name)
		for _, p := range before {
			appendPart(b, kk.Name(), p, q+"Span{}")
		}
		fmt.Fprintf(b, "\tspan, err := keyenc.ScopeSpan(key, scope, %t)\n\tif err != nil {\n\t\treturn %sSpan{}, fmt.Errorf(\"encode a key of the kind %s: %%w\", err)\n\t}\n\treturn span, nil\n}\n\n", typed[tenant].Encoding() == model.EncTableTenant, q, kk.Name())
	}

	if len(kk.Parts()) > 1 && len(typed) > 0 && typed[0].Encoding() == model.EncUint && typed[0].UintType() != model.KeyTenantTypeID {
		first := typed[:1]
		fmt.Fprintf(b, "// %sGroupSpan returns the range of the keys of the kind %s with the\n// %s.\n", name, kk.Name(), first[0].Text())
		fmt.Fprintf(b, "func %sGroupSpan(%s) %sSpan {\n\tkey := keys.%s.Tag()\n", name, c.params(first), q, name)
		appendPart(b, kk.Name(), first[0], "")
		b.WriteString("\treturn keyenc.PrefixSpan(key)\n}\n\n")
	}
}

func (c codecPkg) decoder(b *bytes.Buffer, kk model.KeyKind, suffix string) {
	name, typed := kk.Ident(), kk.Typed()
	tenant, hasTenant := kk.TenantIndex()
	results := make([]string, 0, len(typed)+2)
	for _, p := range typed {
		results = append(results, p.Param()+" "+c.partType(p))
	}
	zero := make([]string, 0, len(typed)+2)
	for _, p := range typed {
		switch p.Encoding() {
		case model.EncUint, model.EncUint16:
			zero = append(zero, "0")
		case model.EncUUID:
			zero = append(zero, uuidGoType(p.UUIDType())+"{}")
		case model.EncString:
			zero = append(zero, `""`)
		case model.EncTenant, model.EncTableTenant:
			zero = append(zero, c.q+"Tenant{}")
		case model.EncOpaque:
			panic("opaque key part has no decoder zero value")
		}
	}
	if !kk.Whole() {
		results = append(results, "rest []byte")
		zero = append(zero, "nil")
	}
	results = append(results, "err error")
	fail := strings.Join(zero, ", ")
	arg := "key []byte"
	fmt.Fprintf(b, "// Decode%s%s reads the parts of a key of the kind\n// %s.", name, suffix, kk.Name())
	if !kk.Whole() {
		b.WriteString(" rest is the\n// bytes of the key after them.")
	} else {
		b.WriteString(" It fails when the\n// key has bytes after them.")
	}
	if hasTenant && typed[tenant].Encoding() == model.EncTableTenant {
		arg += ", tenantTypeID ids.TenantTypeID"
		b.WriteString(" tenantTypeID is the tenant type ID of the table\n// of the key, or ids.NoTenantType when the table has no tenant column and the\n// key no tenant ID.")
	}
	fmt.Fprintf(b, "\nfunc Decode%s%s(%s) (%s) {\n", name, suffix, arg, strings.Join(results, ", "))
	if kk.Whole() {
		b.WriteString("\tvar rest []byte\n")
	}
	fmt.Fprintf(b, "\trest, err = keyenc.CutTag(key, keys.%s)\n\tif err != nil {\n\t\treturn %s, err\n\t}\n", name, fail)
	hasUUID := false
	for _, p := range typed {
		if p.Encoding() == model.EncUUID {
			hasUUID = true
			break
		}
	}
	if hasUUID {
		b.WriteString("\tvar raw16 [16]byte\n")
	}
	wrap := fmt.Sprintf("\tif err != nil {\n\t\treturn %s, fmt.Errorf(\"decode a %s key: %%w\", err)\n\t}\n", fail, kk.Name())
	for _, p := range typed {
		v := p.Param()
		switch p.Encoding() {
		case model.EncUint:
			gt := uintGoType(p.UintType())
			decoder := "DecodeUint"
			if gt != "uint64" {
				decoder = "Decode" + strings.TrimPrefix(gt, "ids.")
			}
			fmt.Fprintf(b, "\t%s, rest, err = keyenc.%s(rest)\n%s", v, decoder, wrap)
		case model.EncUint16:
			fmt.Fprintf(b, "\t%s, rest, err = keyenc.DecodeUint16(rest)\n%s", v, wrap)
		case model.EncUUID:
			fmt.Fprintf(b, "\traw16, rest, err = keyenc.DecodeBytes16(rest)\n%s", wrap)
			fmt.Fprintf(b, "\t%s, err = %s(raw16[:])\n%s", v, uuidConstructor(p.UUIDType()), wrap)
		case model.EncString:
			decoder := "DecodeString"
			if p.StringType() == model.KeyStringShardID {
				decoder = "DecodeShardID"
			}
			fmt.Fprintf(b, "\t%s, rest, err = keyenc.%s(rest)\n%s", v, decoder, wrap)
		case model.EncTenant:
			fmt.Fprintf(b, "\ttenant, rest, err = keyenc.DecodeTenant(rest)\n%s", wrap)
		case model.EncTableTenant:
			fmt.Fprintf(b, "\ttenant, rest, err = keyenc.DecodeTableTenant(rest, tenantTypeID)\n%s", wrap)
		case model.EncOpaque:
			panic("opaque key part cannot be decoded")
		}
	}
	names := make([]string, len(typed))
	for i, p := range typed {
		names[i] = p.Param()
	}
	if kk.Whole() {
		last := typed[len(typed)-1].Text()
		fmt.Fprintf(b, "\tif len(rest) != 0 {\n\t\treturn %s, fmt.Errorf(\"decode a %s key: the key has %%d bytes after the %s\", len(rest))\n\t}\n", fail, kk.Name(), last)
		fmt.Fprintf(b, "\treturn %s, nil\n}\n\n", strings.Join(names, ", "))
		return
	}
	fmt.Fprintf(b, "\treturn %s, rest, nil\n}\n\n", strings.Join(names, ", "))
}

func writeKeyGroups(b *bytes.Buffer, kinds []model.KeyKind) {
	b.WriteString(`// Group returns the length of the prefix of key that names the group of key
// in the storage engine: the tag of the kind of key and the first part after
// the tag. So the rows of one table are one group, and the entries of the
// indexes of that table are another. The storage engine puts the large values
// of a group into value files of that group alone, so that the delete of the
// range of a table removes its value files without a read.
//
// The first part groups the keys of a kind when it is a tenant ID, or an
// unsigned integer of the encoding "uint" other than a tenant type ID. The
// group of every other kind is its tag alone, such as a kind with no part, a
// kind whose first part is a tenant type ID, and a kind whose first part the
// list of the kinds does not describe. The group of a key that no tag begins is the empty prefix, and a
// key that ends inside its first part, or whose first part is not a valid
// encoding, has the group of its tag. Group returns the same length for the
// same key, from 0 to len(key). The group changes no read of the storage
// engine.
func Group(key []byte) int {
	kind, ok := keys.KindOf(key)
	if !ok {
		return 0
	}
	tag := len(kind.Tag())
	var rest []byte
	var err error
	switch kind {
`)
	var uints, tenants []string
	for _, kk := range kinds {
		if typed := kk.Typed(); len(typed) > 0 {
			switch typed[0].Encoding() {
			case model.EncUint:
				if typed[0].UintType() != model.KeyTenantTypeID {
					uints = append(uints, "keys."+kk.Ident())
				}
			case model.EncTenant:
				tenants = append(tenants, "keys."+kk.Ident())
			case model.EncUint16, model.EncUUID, model.EncString, model.EncTableTenant, model.EncOpaque:
			}
		}
	}
	if len(uints) > 0 {
		fmt.Fprintf(b, "\tcase %s:\n\t\t_, rest, err = keyenc.DecodeUint(key[tag:])\n", strings.Join(uints, ", "))
	}
	if len(tenants) > 0 {
		fmt.Fprintf(b, "\tcase %s:\n\t\t_, rest, err = keyenc.DecodeTenant(key[tag:])\n", strings.Join(tenants, ", "))
	}
	b.WriteString(`	default:
		return tag
	}
	if err != nil {
		return tag
	}
	return len(key) - len(rest)
}

// GroupID returns the kind of key and the unsigned integer of its first
// part, such as the ID of the table of a row. ok is false when no tag begins
// key, when the first part of the kind is not an unsigned integer that groups
// its keys, and when the key does not hold a valid one.
func GroupID(key []byte) (kind keys.Kind, id uint64, ok bool) {
	kind, found := keys.KindOf(key)
	if !found {
		return keys.Kind{}, 0, false
	}
	switch kind {
`)
	if len(uints) > 0 {
		fmt.Fprintf(b, "\tcase %s:\n\t\tid, _, err := keyenc.DecodeUint(key[len(kind.Tag()):])\n\t\treturn kind, id, err == nil\n", strings.Join(uints, ", "))
	}
	b.WriteString("\t}\n\treturn kind, 0, false\n}\n")
}

func writeTableKinds(b *bytes.Buffer, kinds []model.KeyKind, packages map[string]string) {
	var table []model.KeyKind
	for _, kk := range kinds {
		if packages[kk.Name()] == tableKeys {
			table = append(table, kk)
		}
	}
	b.WriteString(`// Kinds declares one method for each key kind mapped to package tablekey.
// A type that lacks a method for any kind does not compile as Kinds[T], so
// adding a table key kind requires every consumer to classify it.
type Kinds[T any] interface {
`)
	for _, kk := range table {
		fmt.Fprintf(b, "\t%s() T\n", kk.Ident())
	}
	b.WriteString(`}

// KindValue pairs one tablekey kind with its value from Kinds[T].
type KindValue[T any] struct {
	Kind  keys.Kind
	Value T
}

// KindValues returns every tablekey kind paired with its value from k, in the
// order of defs/keys.txtpb.
func KindValues[T any](k Kinds[T]) []KindValue[T] {
	return []KindValue[T]{
`)
	for _, kk := range table {
		fmt.Fprintf(b, "\t\t{Kind: keys.%s, Value: k.%s()},\n", kk.Ident(), kk.Ident())
	}
	b.WriteString(`	}
}

// MatchKind returns the value from k for kind and true when kind is mapped to
// package tablekey, or the zero T and false otherwise.
func MatchKind[T any](kind keys.Kind, k Kinds[T]) (T, bool) {
	switch kind {
`)
	for _, kk := range table {
		fmt.Fprintf(b, "\tcase keys.%s:\n\t\treturn k.%s(), true\n", kk.Ident(), kk.Ident())
	}
	b.WriteString(`	}
	var zero T
	return zero, false
}
`)
}
