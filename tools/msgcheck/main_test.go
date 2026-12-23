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

func TestAnalyzerKeepsTheNamesOfNamedInTheirPackage(t *testing.T) {
	a := newAnalyzer(map[pkgType]string{{"github.com/osmiadb/osmia/internal/named", "Name"}: "Text"})
	analysistest.Run(t, analysistest.TestData(), a,
		"github.com/osmiadb/osmia/internal/named",
		"github.com/osmiadb/osmia/internal/launder",
		"github.com/osmiadb/osmia/internal/gen/defs/gennamed",
	)
}

func TestAnalyzerGuardsAuthzSubject(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), Analyzer,
		"github.com/osmiadb/osmia/internal/subjbad",
		"github.com/osmiadb/osmia/internal/queryprocessor",
	)
}

func TestAnalyzerGuardsAuthManifestSecretText(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), Analyzer,
		"github.com/osmiadb/osmia/internal/authmanifestbad",
	)
}
