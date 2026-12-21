package emittm

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/tools/defgen/internal/model"
)

func TestMain(m *testing.M) {
	os.Exit(leakcheck.Run(m))
}

func TestContextualKeywordsAreSortedAndUnique(t *testing.T) {
	t.Parallel()
	if !slices.IsSorted(contextualSQLKeywords) {
		t.Errorf("contextualSQLKeywords is not sorted")
	}
	for i := 1; i < len(contextualSQLKeywords); i++ {
		if contextualSQLKeywords[i] == contextualSQLKeywords[i-1] {
			t.Errorf("contextualSQLKeywords contains duplicate %q", contextualSQLKeywords[i])
		}
	}
}

func TestDialectKeywordsAreSortedAndUnique(t *testing.T) {
	t.Parallel()
	if len(dialectSQLKeywords) == 0 {
		t.Fatal("dialectSQLKeywords is empty")
	}
	if !slices.IsSorted(dialectSQLKeywords) {
		t.Errorf("dialectSQLKeywords is not sorted")
	}
	for i := 1; i < len(dialectSQLKeywords); i++ {
		if dialectSQLKeywords[i] == dialectSQLKeywords[i-1] {
			t.Errorf("dialectSQLKeywords contains duplicate %q", dialectSQLKeywords[i])
		}
	}
	keywords := map[string]bool{"SELECT": true}
	for _, w := range dialectSQLKeywords {
		keywords[w] = true
	}
	taken, err := TakeDialectKeywords(keywords, dialectSQLKeywords)
	if err != nil {
		t.Fatalf("TakeDialectKeywords(dialectSQLKeywords): %v", err)
	}
	if len(taken) != len(dialectSQLKeywords) {
		t.Errorf("len(taken) = %d, want %d", len(taken), len(dialectSQLKeywords))
	}
	for _, w := range dialectSQLKeywords {
		if keywords[w] {
			t.Errorf("dialect keyword %q remained in plain keywords", w)
		}
	}
	if !keywords["SELECT"] {
		t.Error("plain keyword SELECT was removed")
	}
}

func TestTakeDialectKeywordsRejectsAWordThatIsNotAKeyword(t *testing.T) {
	t.Parallel()
	keywords := map[string]bool{"EMIT": true, "SELECT": true}
	got, err := TakeDialectKeywords(keywords, []string{"EMIT"})
	if err != nil {
		t.Fatalf("TakeDialectKeywords: %v", err)
	}
	if !slices.Equal(got, []string{"EMIT"}) || keywords["EMIT"] || !keywords["SELECT"] {
		t.Errorf("got %v and keywords %v, want [EMIT] and only SELECT left", got, keywords)
	}
	if _, err := TakeDialectKeywords(map[string]bool{"SELECT": true}, []string{"EMITT"}); err == nil || !strings.Contains(err.Error(), "EMITT") {
		t.Errorf("TakeDialectKeywords with an unknown word: err = %v, want an error that names EMITT", err)
	}
}

func TestEmitMissingListRejected(t *testing.T) {
	t.Parallel()
	if _, err := Emit(&model.Bundle{}); err == nil || !strings.Contains(err.Error(), "defs/reservedwords.txtpb is missing") {
		t.Errorf("Emit empty bundle: err = %v, want missing reservedwords error", err)
	}
}
