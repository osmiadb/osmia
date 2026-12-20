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
	cli             *CLIList
	events          *EventList
	functions       *FunctionList
	keys            *KeyList
	metrics         *MetricList
	operators       *OperatorList
	reasons         *ReasonsList
	reservedWords   *ReservedWordList
	serverExitCodes *ExitCodeList
	serverFlags     *ServerFlagList
	sqlTypes        *SQLTypeList
	statements      *StatementList
	storageFixed    *FixedValueList
	systemViews     *SystemViewList
}

// Files returns the compiled protobuf file registry used to load the bundle.
func (b *Bundle) Files() *protoregistry.Files { return b.files }

// Docs returns the loaded source documents in sorted path order.
func (b *Bundle) Docs() []SourceDoc { return slices.Clone(b.docs) }

// Generic returns the generic table lists (including metrics) in sorted path order.
func (b *Bundle) Generic() []*GenericList { return slices.Clone(b.generic) }

// CLI returns the CLI list, or nil when defs/cli.txtpb is absent.
func (b *Bundle) CLI() *CLIList { return b.cli }

// Events returns the log event list, or nil when defs/events.txtpb is absent.
func (b *Bundle) Events() *EventList { return b.events }

// Functions returns the SQL function list, or nil when defs/functions.txtpb is absent.
func (b *Bundle) Functions() *FunctionList { return b.functions }

// Keys returns the KV key kind list, or nil when defs/keys.txtpb is absent.
func (b *Bundle) Keys() *KeyList { return b.keys }

// Metrics returns the metric list, or nil when defs/metrics.txtpb is absent.
func (b *Bundle) Metrics() *MetricList { return b.metrics }

// Operators returns the SQL operator list, or nil when defs/operators.txtpb is absent.
func (b *Bundle) Operators() *OperatorList { return b.operators }

// Reasons returns the error reason list, or nil when defs/reasons.txtpb is absent.
func (b *Bundle) Reasons() *ReasonsList { return b.reasons }

// ReservedWords returns the reserved word list, or nil when defs/reservedwords.txtpb is absent.
func (b *Bundle) ReservedWords() *ReservedWordList { return b.reservedWords }

// ServerExitCodes returns the server exit code list, or nil when defs/serverexitcodes.txtpb is absent.
func (b *Bundle) ServerExitCodes() *ExitCodeList { return b.serverExitCodes }

// ServerFlags returns the server flag list, or nil when defs/serverflags.txtpb is absent.
func (b *Bundle) ServerFlags() *ServerFlagList { return b.serverFlags }

// SQLTypes returns the SQL type list, or nil when defs/sqltypes.txtpb is absent.
func (b *Bundle) SQLTypes() *SQLTypeList { return b.sqlTypes }

// Statements returns the SQL statement list, or nil when defs/statements.txtpb is absent.
func (b *Bundle) Statements() *StatementList { return b.statements }

// StorageFixed returns the storage fixed value list, or nil when defs/storagefixed.txtpb is absent.
func (b *Bundle) StorageFixed() *FixedValueList { return b.storageFixed }

// SystemViews returns the system view list, or nil when defs/systemviews.txtpb is absent.
func (b *Bundle) SystemViews() *SystemViewList { return b.systemViews }

// TextEnums returns all enum values whose schema comment supplies table text
// across all loaded lists.
func (b *Bundle) TextEnums() []EnumText {
	var out []EnumText
	if b.functions != nil {
		out = append(out, b.functions.Empties()...)
	}
	if b.operators != nil {
		out = append(out, b.operators.Assocs()...)
	}
	if b.statements != nil {
		out = append(out, b.statements.RPCs()...)
	}
	if b.sqlTypes != nil {
		out = append(out, b.sqlTypes.Patterns().ArgRules()...)
		out = append(out, b.sqlTypes.Patterns().ResultRules()...)
	}
	if b.reasons != nil {
		out = append(out, b.reasons.RetryEnumTexts()...)
	}
	return out
}

// HasDefs reports whether root contains any .txtpb file under DefsDir.
func HasDefs(root fs.FS) (bool, error) {
	paths, err := fs.Glob(root, path.Join(DefsDir, "*.txtpb"))
	if err != nil {
		return false, err
	}
	return len(paths) > 0, nil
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

type loader struct {
	root     fs.FS
	files    *protoregistry.Files
	bundle   *Bundle
	sqlDoc   opt.Val[SourceDoc]
	stmtsDoc opt.Val[SourceDoc]
}

func (l *loader) ensureSQLTypes() (*SQLTypeList, SourceDoc, error) {
	if doc, ok := l.sqlDoc.Get(); ok && l.bundle.sqlTypes != nil {
		return l.bundle.sqlTypes, doc, nil
	}
	list, doc, err := readSQLTypes(l.root, SQLTypesPath, l.files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	l.bundle.sqlTypes = list
	l.sqlDoc = opt.Some(doc)
	return list, doc, nil
}

func (l *loader) ensureStatements() (*StatementList, SourceDoc, error) {
	if doc, ok := l.stmtsDoc.Get(); ok && l.bundle.statements != nil {
		return l.bundle.statements, doc, nil
	}
	list, doc, err := readStatements(l.root, StatementsPath, l.files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	l.bundle.statements = list
	l.stmtsDoc = opt.Some(doc)
	return list, doc, nil
}

func (l *loader) loadOne(p string) (SourceDoc, error) {
	name := strings.TrimSuffix(path.Base(p), ".txtpb")
	switch name {
	case "cli":
		v, doc, err := readCLI(l.root, p, l.files)
		if err == nil {
			l.bundle.cli = v
		}
		return doc, err
	case "events":
		v, doc, err := readEvents(l.root, p, l.files)
		if err == nil {
			l.bundle.events = v
		}
		return doc, err
	case "functions":
		types, _, err := l.ensureSQLTypes()
		if err != nil {
			return SourceDoc{}, err
		}
		v, doc, err := readFunctions(l.root, p, l.files, types)
		if err == nil {
			l.bundle.functions = v
		}
		return doc, err
	case "keys":
		v, doc, err := readKeys(l.root, p, l.files)
		if err == nil {
			l.bundle.keys = v
		}
		return doc, err
	case "metrics":
		v, gen, doc, err := readMetrics(l.root, p, l.files)
		if err == nil {
			l.bundle.metrics = v
			l.bundle.generic = append(l.bundle.generic, gen)
		}
		return doc, err
	case "operators":
		types, _, err := l.ensureSQLTypes()
		if err != nil {
			return SourceDoc{}, err
		}
		v, doc, err := readOperators(l.root, p, l.files, types)
		if err == nil {
			l.bundle.operators = v
		}
		return doc, err
	case "reasons":
		v, doc, err := readReasons(l.root, p, l.files)
		if err == nil {
			l.bundle.reasons = v
		}
		return doc, err
	case "reservedwords":
		v, doc, err := readReservedWords(l.root, p, l.files)
		if err == nil {
			l.bundle.reservedWords = v
		}
		return doc, err
	case "serverexitcodes":
		v, doc, err := readExitCodes(l.root, p, l.files)
		if err == nil {
			l.bundle.serverExitCodes = v
		}
		return doc, err
	case "serverflags":
		v, doc, err := readServerFlags(l.root, p, l.files)
		if err == nil {
			l.bundle.serverFlags = v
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
			l.bundle.storageFixed = v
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
		v, doc, err := readSystemViews(l.root, p, l.files, types, stmts)
		if err == nil {
			l.bundle.systemViews = v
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
