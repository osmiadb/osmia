package model

import (
	"fmt"
	"io/fs"
	"slices"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// MaxExitCode is the largest exit code a process can report.
const MaxExitCode = 255

// ExitCode is one validated server exit code.
type ExitCode struct {
	code    uint64
	meaning string
}

// Code returns the numeric exit code.
func (c ExitCode) Code() uint64 { return c.code }

// Meaning returns when the server exits with this code.
func (c ExitCode) Meaning() string { return c.meaning }

// ExitCodeList is the validated list of server exit codes.
type ExitCodeList struct {
	path  string
	codes []ExitCode
}

// Path returns the slash-separated path of defs/serverexitcodes.txtpb.
func (l *ExitCodeList) Path() string { return l.path }

// Codes returns a copy of the exit codes in list order.
func (l *ExitCodeList) Codes() []ExitCode { return slices.Clone(l.codes) }

func readExitCodes(root fs.FS, p string, files *protoregistry.Files) (*ExitCodeList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	listFields, err := checkFields(md, fieldSpec{"repeated ServerExitCode exit_codes", "exit_codes", protoreflect.MessageKind, true}, retiredSpec)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	cf, err := checkFields(listFields[0].Message(),
		fieldSpec{"uint32 code", "code", protoreflect.Uint32Kind, false},
		fieldSpec{"string meaning", "meaning", protoreflect.StringKind, false},
		fieldSpec{"bool go_runtime", "go_runtime", protoreflect.BoolKind, false},
	)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	l := &ExitCodeList{path: p}
	seen := map[uint64]bool{}
	values := msg.Get(listFields[0]).List()
	for i := range values.Len() {
		m := values.Get(i).Message()
		c := ExitCode{code: m.Get(cf[0]).Uint(), meaning: m.Get(cf[1]).String()}
		switch {
		case c.code > MaxExitCode:
			return nil, SourceDoc{}, fmt.Errorf("%s: item %d: the exit code %d is larger than %d, the largest exit code that a process can report", p, i+1, c.code, MaxExitCode)
		case seen[c.code]:
			return nil, SourceDoc{}, fmt.Errorf("%s: item %d: the exit code %d is not unique", p, i+1, c.code)
		case c.meaning == "":
			return nil, SourceDoc{}, fmt.Errorf("%s: item %d: the exit code %d has no meaning", p, i+1, c.code)
		}
		if err := checkText(p, i, "meaning", c.meaning); err != nil {
			return nil, SourceDoc{}, err
		}
		seen[c.code] = true
		l.codes = append(l.codes, c)
	}
	return l, makeSourceDoc(p, md, msg), nil
}
