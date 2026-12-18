package main

import (
	"bytes"
	"fmt"
	"path"
	"strings"
	"unicode"
)

// keyspaceDir holds the Go package of the codecs of the keys that the
// domains share, and the packages of the codecs of each domain under it.
const keyspaceDir = "internal/format/keyspace"

// keyspaceImport is the import path of the package in keyspaceDir.
const keyspaceImport = "github.com/osmiadb/osmia/" + keyspaceDir

// The packages of the codecs of the keys: the shared package in keyspaceDir,
// and one package under it for each domain.
const (
	sharedKeys   = "keyspace"
	tableKeys    = "tablekey"
	streamKeys   = "streamkey"
	consumerKeys = "consumerkey"
	outboxKeys   = "outboxkey"
)

// keyPackageOrder is the order of the packages of the codecs.
var keyPackageOrder = []string{sharedKeys, tableKeys, streamKeys, consumerKeys, outboxKeys}

// keyPackages gives the package of the codecs of each kind, by the name of
// the kind. checkKeyPackages refuses a kind that it does not name.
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
}

// checkKeyPackages fails when keyPackages gives no package for a kind of
// the list, or names a kind that the list does not have.
func (k *keyList) checkKeyPackages() error {
	names := map[string]bool{}
	for _, kk := range k.kinds {
		names[kk.name] = true
		if _, ok := keyPackages[kk.name]; !ok {
			return fmt.Errorf("%s: the kind %s has no package of codecs in tools/defgen", k.path, kk.name)
		}
	}
	for name := range keyPackages {
		if !names[name] {
			return fmt.Errorf("%s: tools/defgen gives a package of codecs to the kind %s, which the list does not have", k.path, name)
		}
	}
	return nil
}

// keyPackageDir returns the directory of the package pkg of the codecs.
func keyPackageDir(pkg string) string {
	if pkg == sharedKeys {
		return keyspaceDir
	}
	return path.Join(keyspaceDir, pkg)
}

// codecPkg is the package that a generated file of codecs is in.
type codecPkg struct {
	name string
	// q qualifies the types of the shared package: empty in that package,
	// and "keyspace." in the others.
	q string
}

// typed returns the parts of the kind that the generated code builds and
// reads: the parts before the first part that the list does not describe.
func (kk keyKind) typed() []keyPart {
	for i, p := range kk.parts {
		if p.encoding == encOpaque {
			return kk.parts[:i]
		}
	}
	return kk.parts
}

// whole reports whether the typed parts are the whole key.
func (kk keyKind) whole() bool { return len(kk.typed()) == len(kk.parts) }

// tenant returns the position of the tenant ID in the typed parts, or -1.
func (kk keyKind) tenant() int {
	for i, p := range kk.typed() {
		if p.encoding == encTenant || p.encoding == encTableTenant {
			return i
		}
	}
	return -1
}

// partWords returns the words of the name of a part, without the note in
// parentheses.
func partWords(name string) []string {
	if i := strings.IndexByte(name, '('); i >= 0 {
		name = name[:i]
	}
	return strings.FieldsFunc(name, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
}

// partParam returns the name of the Go parameter of a part: its words in
// lower camel case. The parameter of a tenant ID is tenant.
func partParam(p keyPart) string {
	if p.encoding == encTenant || p.encoding == encTableTenant {
		return "tenant"
	}
	var b strings.Builder
	for i, w := range partWords(p.name) {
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

// partText returns the name of a part for a comment or a message, without
// the note in parentheses.
func partText(p keyPart) string { return strings.Join(partWords(p.name), " ") }

// uintTypes gives the Go type of each part with the encoding uint, by the
// words of the name of the part. Each such part names an ID of a kind of the
// package ids, or a count of hours since the Unix epoch.
var uintTypes = map[string]uintType{
	"table ID":      {goType: "ids.ObjectID"},
	"object ID":     {goType: "ids.ObjectID"},
	"namespace ID":  {goType: "ids.ObjectID"},
	"consumer ID":   {goType: "ids.ObjectID"},
	"token ID":      {goType: "ids.ObjectID"},
	"stream ID":     {goType: "ids.ObjectID"},
	"schedule ID":   {goType: "ids.ObjectID"},
	"index ID":      {goType: "ids.IndexID"},
	"constraint ID": {goType: "ids.ConstraintID"},
	"column ID":     {goType: "ids.ColumnID"},
	"row ID":        {goType: "ids.RowID"},
	"chunk ID":      {goType: "ids.ChunkID"},
	"job ID":        {goType: "ids.JobID"},
	"emit hour":     {goType: "uint64"},
	"retire hour":   {goType: "uint64"},
}

// uintType is the Go type of a part with the encoding uint.
type uintType struct {
	goType string
}

// uintTypeOf returns the Go type of the part p with the encoding uint. ok is
// false when uintTypes has no entry for the name of p.
func uintTypeOf(p keyPart) (t uintType, ok bool) {
	t, ok = uintTypes[strings.Join(partWords(p.name), " ")]
	return t, ok
}

// partType returns the Go type of the parameter of a part. checkParts
// refuses a part with the encoding uint that uintTypes does not name.
func (c codecPkg) partType(p keyPart) string {
	switch p.encoding {
	case encUint:
		t, _ := uintTypeOf(p)
		return t.goType
	case encString:
		return "string"
	}
	return c.q + "Tenant"
}

// params returns the parameter list of parts, such as
// "tableID uint64, tenant Tenant".
func (c codecPkg) params(parts []keyPart) string {
	out := make([]string, len(parts))
	for i, p := range parts {
		out[i] = partParam(p) + " " + c.partType(p)
	}
	return strings.Join(out, ", ")
}

// appendPart writes the statement that appends the part p to key. A part
// with a tenant ID can fail, and the statement then returns fail.
func appendPart(b *bytes.Buffer, kind string, p keyPart, fail string) {
	switch p.encoding {
	case encUint:
		appender := "AppendID"
		if t, _ := uintTypeOf(p); t.goType == "uint64" {
			appender = "AppendUint"
		}
		fmt.Fprintf(b, "\tkey = keyenc.%s(key, %s)\n", appender, partParam(p))
	case encString:
		fmt.Fprintf(b, "\tkey = keyenc.AppendString(key, %s)\n", partParam(p))
	case encTenant:
		fmt.Fprintf(b, "\tkey, err := keyenc.AppendTenant(key, tenant)\n\tif err != nil {\n\t\treturn %s, fmt.Errorf(\"encode a key of the kind %s: %%w\", err)\n\t}\n", fail, kind)
	case encTableTenant:
		fmt.Fprintf(b, "\tkey, err := keyenc.AppendTableTenant(key, tenant)\n\tif err != nil {\n\t\treturn %s, fmt.Errorf(\"encode a key of the kind %s: %%w\", err)\n\t}\n", fail, kind)
	}
}

// codecFiles returns the Go files of the codecs of the keys, by their
// paths: for each kind, the functions that build and read the parts that the
// list describes, and the ranges that those parts give. The file of each
// package holds the kinds that keyPackages gives it, and the file of the
// shared package also holds Group and GroupID, which read a key of any kind.
func (k *keyList) codecFiles() (outputs, error) {
	if err := k.checkKeyPackages(); err != nil {
		return nil, err
	}
	out := outputs{}
	for _, name := range keyPackageOrder {
		c := codecPkg{name: name, q: "keyspace."}
		if name == sharedKeys {
			c.q = ""
		}
		var b bytes.Buffer
		fmt.Fprintf(&b, "// Code generated by tools/defgen from %s. DO NOT EDIT.\n\n", k.path)
		fmt.Fprintf(&b, "package %s\n\nimport (\n\t\"fmt\"\n\n\t\"github.com/osmiadb/osmia/internal/format/ids\"\n\t\"github.com/osmiadb/osmia/internal/gen/defs/keys\"\n\t\"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc\"\n", name)
		if c.q != "" {
			fmt.Fprintf(&b, "\t%q\n", keyspaceImport)
		}
		b.WriteString(")\n\n// used keeps the imports in use when no kind needs one of them.\nvar (\n\t_ = fmt.Errorf\n\t_ ids.ObjectID\n")
		if c.q != "" {
			b.WriteString("\t_ keyspace.Span\n")
		}
		b.WriteString(")\n\n")
		for _, kk := range k.kinds {
			if keyPackages[kk.name] == name {
				c.kindCodec(&b, kk)
			}
		}
		if name == sharedKeys {
			k.groups(&b)
		}
		src, err := formatGo(k.path, b.Bytes())
		if err != nil {
			return nil, err
		}
		out[path.Join(keyPackageDir(name), "zz_generated.go")] = src
	}
	return out, nil
}

// kindCodec writes the functions of one kind.
func (c codecPkg) kindCodec(b *bytes.Buffer, kk keyKind) {
	name, typed, tenant := goName(kk.name), kk.typed(), kk.tenant()
	suffix, what := "Key", "the key"
	if !kk.whole() {
		suffix, what = "Prefix", "the bytes at the start of each key"
	}
	of := ""
	if len(typed) > 0 {
		texts := make([]string, len(typed))
		for i, p := range typed {
			texts[i] = "the " + partText(p)
		}
		of = "\n// with " + strings.Join(texts, ", ")
	}

	// The function that builds the key, or its start.
	ret, fail, end := "[]byte", "", "\treturn key\n"
	q := c.q
	if tenant >= 0 {
		ret, fail, end = "([]byte, error)", "nil", "\treturn key, nil\n"
	}
	fmt.Fprintf(b, "// %s%s returns %s of the kind %s%s.\n", name, suffix, what, kk.name, of)
	if tenant >= 0 && typed[tenant].encoding == encTableTenant {
		b.WriteString("// The key has a tenant ID only when tenant has one: NoTenant is for a table\n// without a tenant column.\n")
	}
	if tenant >= 0 {
		b.WriteString("// It fails when the tenant type ID is not valid, or when the tenant ID has\n// the byte that ends a tenant ID in a key.\n")
	}
	fmt.Fprintf(b, "func %s%s(%s) %s {\n\tkey := keys.%s.Tag()\n", name, suffix, c.params(typed), ret, name)
	for _, p := range typed {
		appendPart(b, kk.name, p, fail)
	}
	b.WriteString(end + "}\n\n")

	// The function that reads the key, or its start.
	if len(typed) > 0 {
		c.decoder(b, kk, suffix)
	}

	// The range of the keys of one tenant, or of every tenant.
	if tenant >= 0 {
		before := typed[:tenant]
		args := c.params(before)
		if args != "" {
			args += ", "
		}
		fmt.Fprintf(b, "// %sSpan returns the range of the keys of the kind %s in the\n// scope: the keys of one tenant, the keys with no tenant ID, the keys of a\n// tenant type in a half-open bucket range, or, for AllTenants, the keys of every tenant. It fails when\n// the tenant ID has the byte that ends a tenant ID in a key, or when a\n// bucket range is not valid.\n", name, kk.name)
		fmt.Fprintf(b, "func %sSpan(%sscope %sScope) (%sSpan, error) {\n\tkey := keys.%s.Tag()\n", name, args, q, q, name)
		for _, p := range before {
			appendPart(b, kk.name, p, q+"Span{}")
		}
		fmt.Fprintf(b, "\tspan, err := keyenc.ScopeSpan(key, scope, %t)\n\tif err != nil {\n\t\treturn %sSpan{}, fmt.Errorf(\"encode a key of the kind %s: %%w\", err)\n\t}\n\treturn span, nil\n}\n\n", typed[tenant].encoding == encTableTenant, q, kk.name)
	}

	// The range of the group: the keys with one value of the first part.
	if len(kk.parts) > 1 && typed != nil && len(typed) > 0 && typed[0].encoding == encUint {
		first := typed[:1]
		fmt.Fprintf(b, "// %sGroupSpan returns the range of the keys of the kind %s with the\n// %s.\n", name, kk.name, partText(first[0]))
		fmt.Fprintf(b, "func %sGroupSpan(%s) %sSpan {\n\tkey := keys.%s.Tag()\n", name, c.params(first), q, name)
		appendPart(b, kk.name, first[0], "")
		b.WriteString("\treturn keyenc.PrefixSpan(key)\n}\n\n")
	}
}

// decoder writes the function that reads the typed parts of a key of kk.
func (c codecPkg) decoder(b *bytes.Buffer, kk keyKind, suffix string) {
	name, typed, tenant := goName(kk.name), kk.typed(), kk.tenant()
	results := make([]string, 0, len(typed)+2)
	for _, p := range typed {
		results = append(results, partParam(p)+" "+c.partType(p))
	}
	zero := make([]string, 0, len(typed)+2)
	for _, p := range typed {
		switch p.encoding {
		case encUint:
			zero = append(zero, "0")
		case encString:
			zero = append(zero, `""`)
		default:
			zero = append(zero, c.q+"Tenant{}")
		}
	}
	if !kk.whole() {
		results = append(results, "rest []byte")
		zero = append(zero, "nil")
	}
	results = append(results, "err error")
	fail := strings.Join(zero, ", ")
	arg := "key []byte"
	fmt.Fprintf(b, "// Decode%s%s reads the parts of a key of the kind\n// %s.", name, suffix, kk.name)
	if !kk.whole() {
		b.WriteString(" rest is the\n// bytes of the key after them.")
	} else {
		b.WriteString(" It fails when the\n// key has bytes after them.")
	}
	if tenant >= 0 && typed[tenant].encoding == encTableTenant {
		arg += ", tenantTypeID ids.TenantTypeID"
		b.WriteString(" tenantTypeID is the tenant type ID of the table\n// of the key, or ids.NoTenantType when the table has no tenant column and the\n// key no tenant ID.")
	}
	fmt.Fprintf(b, "\nfunc Decode%s%s(%s) (%s) {\n", name, suffix, arg, strings.Join(results, ", "))
	if kk.whole() {
		b.WriteString("\tvar rest []byte\n")
	}
	fmt.Fprintf(b, "\trest, err = keyenc.CutTag(key, keys.%s)\n\tif err != nil {\n\t\treturn %s, err\n\t}\n", name, fail)
	wrap := fmt.Sprintf("\tif err != nil {\n\t\treturn %s, fmt.Errorf(\"decode a %s key: %%w\", err)\n\t}\n", fail, kk.name)
	for _, p := range typed {
		v := partParam(p)
		switch p.encoding {
		case encUint:
			t, _ := uintTypeOf(p)
			decoder := "DecodeUint"
			if t.goType != "uint64" {
				decoder = "Decode" + strings.TrimPrefix(t.goType, "ids.")
			}
			fmt.Fprintf(b, "\t%s, rest, err = keyenc.%s(rest)\n%s", v, decoder, wrap)
		case encString:
			fmt.Fprintf(b, "\t%s, rest, err = keyenc.DecodeString(rest)\n%s", v, wrap)
		case encTenant:
			fmt.Fprintf(b, "\ttenant, rest, err = keyenc.DecodeTenant(rest)\n%s", wrap)
		case encTableTenant:
			fmt.Fprintf(b, "\ttenant, rest, err = keyenc.DecodeTableTenant(rest, tenantTypeID)\n%s", wrap)
		}
	}
	names := make([]string, len(typed))
	for i, p := range typed {
		names[i] = partParam(p)
	}
	if kk.whole() {
		last := partText(typed[len(typed)-1])
		fmt.Fprintf(b, "\tif len(rest) != 0 {\n\t\treturn %s, fmt.Errorf(\"decode a %s key: the key has %%d bytes after the %s\", len(rest))\n\t}\n", fail, kk.name, last)
		fmt.Fprintf(b, "\treturn %s, nil\n}\n\n", strings.Join(names, ", "))
		return
	}
	fmt.Fprintf(b, "\treturn %s, rest, nil\n}\n\n", strings.Join(names, ", "))
}

// groups writes Group and GroupID, which read the first part of a key of any
// kind.
func (k *keyList) groups(b *bytes.Buffer) {
	b.WriteString(`// Group returns the length of the prefix of key that names the group of key
// in the storage engine: the tag of the kind of key and the first part after
// the tag. So the rows of one table are one group, and the entries of the
// indexes of that table are another. The storage engine puts the large values
// of a group into value files of that group alone, so that the delete of the
// range of a table removes its value files without a read.
//
// The first part of a kind is an unsigned integer or a tenant ID. The group
// of a kind whose first part is neither is its tag alone: the kinds with no
// part, and the kinds whose first part the list of the kinds does not
// describe. The group of a key that no tag begins is the empty prefix, and a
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
	for _, kk := range k.kinds {
		if typed := kk.typed(); len(typed) > 0 {
			switch typed[0].encoding {
			case encUint:
				uints = append(uints, "keys."+goName(kk.name))
			case encTenant:
				tenants = append(tenants, "keys."+goName(kk.name))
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
// key, when the first part of the kind is not an unsigned integer, and when
// the key does not hold a valid one.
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
