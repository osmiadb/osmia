package model

import (
	"fmt"
	"io/fs"
	"regexp"
	"slices"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

var reservedWordRE = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)

// IsReservedWord reports whether s has the syntax of an uppercase SQL reserved word.
func IsReservedWord(s string) bool { return reservedWordRE.MatchString(s) }

// ReservedWordList is the validated list of SQL reserved words.
type ReservedWordList struct {
	path  string
	words []string
}

// Path returns the slash-separated path of defs/reservedwords.txtpb.
func (l *ReservedWordList) Path() string { return l.path }

// Words returns a copy of the reserved words in list order.
func (l *ReservedWordList) Words() []string { return slices.Clone(l.words) }

func readReservedWords(root fs.FS, p string, files *protoregistry.Files) (*ReservedWordList, SourceDoc, error) {
	data, md, err := readSource(root, p, files)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	listFields, err := checkFields(md, fieldSpec{"repeated ReservedWord words", "words", protoreflect.MessageKind, true}, retiredSpec)
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	wf, err := checkFields(listFields[0].Message(), fieldSpec{"string name", "name", protoreflect.StringKind, false})
	if err != nil {
		return nil, SourceDoc{}, fmt.Errorf("%s: %w", p, err)
	}
	msg, err := unmarshal(p, md, data)
	if err != nil {
		return nil, SourceDoc{}, err
	}
	l := &ReservedWordList{path: p}
	seen := map[string]bool{}
	values := msg.Get(listFields[0]).List()
	for i := range values.Len() {
		w := values.Get(i).Message().Get(wf[0]).String()
		switch {
		case !reservedWordRE.MatchString(w):
			return nil, SourceDoc{}, fmt.Errorf("%s: item %d: the word %q must be uppercase letters, digits, and \"_\", and begin with a letter, because the lexer looks up the upper case spelling of an identifier", p, i+1, w)
		case seen[w]:
			return nil, SourceDoc{}, fmt.Errorf("%s: item %d: the word %q is not unique", p, i+1, w)
		}
		seen[w] = true
		l.words = append(l.words, w)
	}
	return l, makeSourceDoc(p, md, msg), nil
}
