package main

import (
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"
)

func TestAnalyzerReportsWhatChangesFromRunToRun(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), Analyzer,
		"github.com/osmiadb/osmia/internal/storage/statemachine",
		"github.com/osmiadb/osmia/internal/storage/dep",
		"github.com/osmiadb/osmia/internal/storage/dep2",
		"github.com/osmiadb/osmia/internal/storage/initbad",
	)
}
