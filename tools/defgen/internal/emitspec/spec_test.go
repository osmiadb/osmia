package emitspec

import (
	"os"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/tools/defgen/internal/model"
)

func TestMain(m *testing.M) {
	os.Exit(leakcheck.Run(m))
}

func TestEmitNilFilesRejected(t *testing.T) {
	if _, err := Emit(&model.Bundle{}, "0.0.0"); err == nil || !strings.Contains(err.Error(), FileName) {
		t.Errorf("Emit with nil files: err = %v, want error mentioning %s", err, FileName)
	}
}
