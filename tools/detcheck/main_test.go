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
		"github.com/osmiadb/osmia/internal/adjudicator",
		"github.com/osmiadb/osmia/internal/storage/ifacepkg",
		"github.com/osmiadb/osmia/internal/storage/consumerpkg",
		"github.com/osmiadb/osmia/internal/storage/implpkg",
		"github.com/osmiadb/osmia/internal/storage/wirepkg",
	)
}

func TestAnalyzerReportsTheGoroutinesOfTheProductOutsideTheExecutor(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), Analyzer,
		"github.com/osmiadb/osmia/internal/node",
		"github.com/osmiadb/osmia/internal/storage/usesnode",
		"github.com/osmiadb/osmia/internal/environment/vfs",
		"github.com/osmiadb/osmia/cmd/osmia",
		"github.com/osmiadb/osmia/internal/testkit/helper",
		"github.com/osmiadb/osmia/internal/testkit/leakcheck",
		"github.com/osmiadb/osmia/internal/testkit/procrunner",
		"github.com/osmiadb/osmia/internal/journal/journaltest",
	)
}

func TestAnalyzerChecksOraclePackages(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), Analyzer,
		"github.com/osmiadb/osmia/test/harness/check/subcheck",
		"github.com/osmiadb/osmia/test/conformance",
	)
}

func TestIsOraclePkg(t *testing.T) {
	want := map[string]bool{
		"github.com/osmiadb/osmia/test/harness/sqlmodel":         true,
		"github.com/osmiadb/osmia/test/harness/history":          true,
		"github.com/osmiadb/osmia/test/harness/workload":         true,
		"github.com/osmiadb/osmia/test/harness/check":            true,
		"github.com/osmiadb/osmia/test/harness/check/txmodel":    true,
		"github.com/osmiadb/osmia/test/rangegen":                 true,
		"github.com/osmiadb/osmia/test/querygen":                 true,
		"github.com/osmiadb/osmia/test/harness/check.test":       false,
		"github.com/osmiadb/osmia/test/harness/check_test":       false,
		"github.com/osmiadb/osmia/test/conformance":              false,
		"github.com/osmiadb/osmia/test/harness":                  false,
		"github.com/osmiadb/osmia/test/rangegen2":                false,
		"github.com/osmiadb/osmia/internal/storage/statemachine": false,
	}
	for pkg, w := range want {
		if got := isOraclePkg(pkg); got != w {
			t.Errorf("isOraclePkg(%q) = %v, want %v", pkg, got, w)
		}
	}
}
