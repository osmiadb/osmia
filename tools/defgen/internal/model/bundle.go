// Package model loads, validates, and represents OsmiaDB definition lists as
// an immutable intermediate model consumed by code and specification emitters.
//
// Invariants:
//   - Only Load constructs a validated Bundle; all model types keep their
//     fields unexported and return copies of internal slices so emitters cannot
//     mutate loaded state.
//   - Each .txtpb file under defs/ is read and unmarshaled at most once per
//     Load call; cross-list validation (functions, operators, systemviews) and
//     retired-name checks reuse the already-loaded models and messages.
//   - SourceDoc.CloneMessage returns an independent protobuf clone so callers
//     that strip retired fields cannot alter the Bundle.
package model

import (
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// DefsDir holds the data of the lists, one .txtpb file for each list.
const DefsDir = "defs"

// SourceDoc holds the validated raw protobuf metadata and message of one
// definition list for format-neutral export.
type SourceDoc struct {
	name string
	path string
	desc protoreflect.MessageDescriptor
	msg  protoreflect.Message
}

// Name returns the base name of the list without ".txtpb".
func (d SourceDoc) Name() string { return d.name }

// Path returns the slash-separated path of the .txtpb file from the repo root.
func (d SourceDoc) Path() string { return d.path }

// Descriptor returns the protobuf message descriptor of the list.
func (d SourceDoc) Descriptor() protoreflect.MessageDescriptor { return d.desc }

// CloneMessage returns an independent clone of the parsed protobuf message.
func (d SourceDoc) CloneMessage() protoreflect.Message {
	return proto.Clone(d.msg.Interface()).ProtoReflect()
}

// Bundle is the immutable validated model of all definition files under defs/
// together with the compiled protobuf file registry.
type Bundle struct {
	files           *protoregistry.Files
	docs            []SourceDoc
	generic         []*GenericList
	cli             opt.Val[CLIList]
	events          opt.Val[EventList]
	functions       opt.Val[FunctionList]
	keys            opt.Val[KeyList]
	metrics         opt.Val[MetricList]
	operators       opt.Val[OperatorList]
	reasons         opt.Val[ReasonsList]
	reservedWords   opt.Val[ReservedWordList]
	serverExitCodes opt.Val[ExitCodeList]
	serverFlags     opt.Val[ServerFlagList]
	sqlTypes        opt.Val[SQLTypeList]
	statements      opt.Val[StatementList]
	storageFixed    opt.Val[FixedValueList]
	systemViews     opt.Val[SystemViewList]
}

// HasSchemas reports whether the bundle carries compiled protobuf schemas.
func (b *Bundle) HasSchemas() bool { return b.files != nil }

// RangeFilesByPackage calls f for each compiled protobuf file in pkg until f
// returns false. It does nothing when the bundle has no compiled schemas.
func (b *Bundle) RangeFilesByPackage(pkg protoreflect.FullName, f func(protoreflect.FileDescriptor) bool) {
	if b.files == nil {
		return
	}
	b.files.RangeFilesByPackage(pkg, f)
}

// Docs returns the loaded source documents in sorted path order.
func (b *Bundle) Docs() []SourceDoc { return slices.Clone(b.docs) }

// Generic returns the generic table lists (including metrics) in sorted path order.
func (b *Bundle) Generic() []*GenericList { return slices.Clone(b.generic) }

// CLI returns the CLI list and true, or false when defs/cli.txtpb is absent.
func (b *Bundle) CLI() (CLIList, bool) { return b.cli.Get() }

// Events returns the log event list and true, or false when defs/events.txtpb is absent.
func (b *Bundle) Events() (EventList, bool) { return b.events.Get() }

// Functions returns the SQL function list and true, or false when defs/functions.txtpb is absent.
func (b *Bundle) Functions() (FunctionList, bool) { return b.functions.Get() }

// Keys returns the KV key kind list and true, or false when defs/keys.txtpb is absent.
func (b *Bundle) Keys() (KeyList, bool) { return b.keys.Get() }

// Metrics returns the metric list and true, or false when defs/metrics.txtpb is absent.
func (b *Bundle) Metrics() (MetricList, bool) { return b.metrics.Get() }

// Operators returns the SQL operator list and true, or false when defs/operators.txtpb is absent.
func (b *Bundle) Operators() (OperatorList, bool) { return b.operators.Get() }

// Reasons returns the error reason list and true, or false when defs/reasons.txtpb is absent.
func (b *Bundle) Reasons() (ReasonsList, bool) { return b.reasons.Get() }

// ReservedWords returns the reserved word list and true, or false when defs/reservedwords.txtpb is absent.
func (b *Bundle) ReservedWords() (ReservedWordList, bool) { return b.reservedWords.Get() }

// ServerExitCodes returns the server exit code list and true, or false when defs/serverexitcodes.txtpb is absent.
func (b *Bundle) ServerExitCodes() (ExitCodeList, bool) { return b.serverExitCodes.Get() }

// ServerFlags returns the server flag list and true, or false when defs/serverflags.txtpb is absent.
func (b *Bundle) ServerFlags() (ServerFlagList, bool) { return b.serverFlags.Get() }

// SQLTypes returns the SQL type list and true, or false when defs/sqltypes.txtpb is absent.
func (b *Bundle) SQLTypes() (SQLTypeList, bool) { return b.sqlTypes.Get() }

// Statements returns the SQL statement list and true, or false when defs/statements.txtpb is absent.
func (b *Bundle) Statements() (StatementList, bool) { return b.statements.Get() }

// StorageFixed returns the storage fixed value list and true, or false when defs/storagefixed.txtpb is absent.
func (b *Bundle) StorageFixed() (FixedValueList, bool) { return b.storageFixed.Get() }

// SystemViews returns the system view list and true, or false when defs/systemviews.txtpb is absent.
func (b *Bundle) SystemViews() (SystemViewList, bool) { return b.systemViews.Get() }

// TextEnums returns all enum values whose schema comment supplies table text
// across all loaded lists.
func (b *Bundle) TextEnums() []EnumText {
	var out []EnumText
	if l, ok := b.functions.Get(); ok {
		out = append(out, l.Empties()...)
	}
	if l, ok := b.operators.Get(); ok {
		out = append(out, l.Assocs()...)
	}
	if l, ok := b.statements.Get(); ok {
		out = append(out, l.RPCs()...)
	}
	if l, ok := b.sqlTypes.Get(); ok {
		out = append(out, l.Patterns().ArgRules()...)
		out = append(out, l.Patterns().ResultRules()...)
	}
	if l, ok := b.reasons.Get(); ok {
		out = append(out, l.RetryEnumTexts()...)
	}
	return out
}

// Load reads and validates every .txtpb file under defs/ in root using files
// as the compiled protobuf schema registry. When root has no .txtpb files
// under defs/, Load returns an empty Bundle carrying files without error.
func Load(root fs.FS, files *protoregistry.Files) (*Bundle, error) {
	paths, err := fs.Glob(root, path.Join(DefsDir, "*.txtpb"))
	if err != nil {
		return nil, err
	}
	slices.Sort(paths)
	b := &Bundle{files: files}
	if len(paths) == 0 {
		return b, nil
	}
	if files == nil {
		return nil, fmt.Errorf("missing compiled protobuf schemas for %s", DefsDir)
	}
	l := &loader{root: root, files: files, bundle: b}
	for _, p := range paths {
		doc, err := l.loadOne(p)
		if err != nil {
			return nil, err
		}
		if err := checkRetired(p, doc.desc, doc.msg); err != nil {
			return nil, err
		}
		b.docs = append(b.docs, doc)
	}
	return b, nil
}

type loadedSQLTypes struct {
	list SQLTypeList
	doc  SourceDoc
}

type loadedStatements struct {
	list StatementList
	doc  SourceDoc
}

type loader struct {
	root     fs.FS
	files    *protoregistry.Files
	bundle   *Bundle
	sqlTypes opt.Val[loadedSQLTypes]
	stmts    opt.Val[loadedStatements]
}

func (l *loader) ensureSQLTypes() (SQLTypeList, SourceDoc, error) {
	if cached, ok := l.sqlTypes.Get(); ok {
		return cached.list, cached.doc, nil
	}
	list, doc, err := readSQLTypes(l.root, SQLTypesPath, l.files)
	if err != nil {
		return SQLTypeList{}, SourceDoc{}, err
	}
	cached := loadedSQLTypes{list: *list, doc: doc}
	l.sqlTypes = opt.Some(cached)
	l.bundle.sqlTypes = opt.Some(cached.list)
	return cached.list, cached.doc, nil
}

func (l *loader) ensureStatements() (StatementList, SourceDoc, error) {
	if cached, ok := l.stmts.Get(); ok {
		return cached.list, cached.doc, nil
	}
	list, doc, err := readStatements(l.root, StatementsPath, l.files)
	if err != nil {
		return StatementList{}, SourceDoc{}, err
	}
	cached := loadedStatements{list: *list, doc: doc}
	l.stmts = opt.Some(cached)
	l.bundle.statements = opt.Some(cached.list)
	return cached.list, cached.doc, nil
}

func (l *loader) loadOne(p string) (SourceDoc, error) {
	name := strings.TrimSuffix(path.Base(p), ".txtpb")
	switch name {
	case "cli":
		v, doc, err := readCLI(l.root, p, l.files)
		if err == nil {
			l.bundle.cli = opt.Some(*v)
		}
		return doc, err
	case "events":
		v, doc, err := readEvents(l.root, p, l.files)
		if err == nil {
			l.bundle.events = opt.Some(*v)
		}
		return doc, err
	case "functions":
		types, _, err := l.ensureSQLTypes()
		if err != nil {
			return SourceDoc{}, err
		}
		v, doc, err := readFunctions(l.root, p, l.files, &types)
		if err == nil {
			l.bundle.functions = opt.Some(*v)
		}
		return doc, err
	case "keys":
		v, doc, err := readKeys(l.root, p, l.files)
		if err == nil {
			l.bundle.keys = opt.Some(*v)
		}
		return doc, err
	case "metrics":
		v, gen, doc, err := readMetrics(l.root, p, l.files)
		if err == nil {
			l.bundle.metrics = opt.Some(*v)
			l.bundle.generic = append(l.bundle.generic, gen)
		}
		return doc, err
	case "operators":
		types, _, err := l.ensureSQLTypes()
		if err != nil {
			return SourceDoc{}, err
		}
		v, doc, err := readOperators(l.root, p, l.files, &types)
		if err == nil {
			l.bundle.operators = opt.Some(*v)
		}
		return doc, err
	case "reasons":
		v, doc, err := readReasons(l.root, p, l.files)
		if err == nil {
			l.bundle.reasons = opt.Some(*v)
		}
		return doc, err
	case "reservedwords":
		v, doc, err := readReservedWords(l.root, p, l.files)
		if err == nil {
			l.bundle.reservedWords = opt.Some(*v)
		}
		return doc, err
	case "serverexitcodes":
		v, doc, err := readExitCodes(l.root, p, l.files)
		if err == nil {
			l.bundle.serverExitCodes = opt.Some(*v)
		}
		return doc, err
	case "serverflags":
		v, doc, err := readServerFlags(l.root, p, l.files)
		if err == nil {
			l.bundle.serverFlags = opt.Some(*v)
		}
		return doc, err
	case "sqltypes":
		_, doc, err := l.ensureSQLTypes()
		return doc, err
	case "statements":
		_, doc, err := l.ensureStatements()
		return doc, err
	case "storagefixed":
		v, doc, err := readStorageFixed(l.root, p, l.files)
		if err == nil {
			l.bundle.storageFixed = opt.Some(*v)
		}
		return doc, err
	case "systemviews":
		types, _, err := l.ensureSQLTypes()
		if err != nil {
			return SourceDoc{}, err
		}
		stmts, _, err := l.ensureStatements()
		if err != nil {
			return SourceDoc{}, err
		}
		v, doc, err := readSystemViews(l.root, p, l.files, &types, &stmts)
		if err == nil {
			l.bundle.systemViews = opt.Some(*v)
		}
		return doc, err
	default:
		gen, doc, err := readGenericList(l.root, p, l.files)
		if err == nil {
			l.bundle.generic = append(l.bundle.generic, gen)
		}
		return doc, err
	}
}
