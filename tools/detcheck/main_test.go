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
		"github.com/osmiadb/osmia/internal/format",
		"github.com/osmiadb/osmia/internal/storage/ifacepkg",
		"github.com/osmiadb/osmia/internal/storage/consumerpkg",
		"github.com/osmiadb/osmia/internal/storage/implpkg",
		"github.com/osmiadb/osmia/internal/storage/wirepkg",
		"github.com/osmiadb/osmia/internal/genheap",
		"github.com/osmiadb/osmia/internal/storage/usesgeneric",
		"github.com/osmiadb/osmia/internal/storage/genifacepkg",
		"github.com/osmiadb/osmia/internal/storage/genconsumerpkg",
		"github.com/osmiadb/osmia/internal/storage/genwirepkg",
	)
}

func TestAnalyzerPropagatesFactsAndRestrictsAllowDirectives(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), Analyzer,
		"github.com/osmiadb/osmia/internal/adjudicator",
		"github.com/osmiadb/osmia/internal/background",
		"github.com/osmiadb/osmia/internal/node",
		"github.com/osmiadb/osmia/internal/storage/usesnode",
		"github.com/osmiadb/osmia/internal/environment/vfs",
	)
}
