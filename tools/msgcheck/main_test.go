package main

import (
	"os"
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestAnalyzerReportsValuesInErrorsAndLogLines(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), Analyzer,
		"github.com/osmiadb/osmia/a",
		"github.com/osmiadb/osmia/internal/helper",
		"github.com/osmiadb/osmia/internal/caller",
	)
}
