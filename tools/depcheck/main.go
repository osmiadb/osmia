// Command depcheck checks that the shipped binary depends only on approved
// external Go modules and imports no cgo ("C").
//
// It runs go list -deps on ./cmd/osmia for both the default build and the
// osmiatest build. Any import of "C" by a non-standard package and any
// reachable non-standard external module outside the target's sorted allowlist
// is reported to standard output.
//
// Run it from the root of the repository:
//
//	go run ./tools/depcheck
//
// The exit code is 0 when every target satisfies its allowlist, 3 when a
// policy violation is found, and 1 when the check cannot run.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
)

const (
	exitOK        = 0
	exitError     = 1
	exitViolation = 3
)

// rootModule is the module path of this repository.
const rootModule = "github.com/osmiadb/osmia"

// tags are the build tags that depcheck checks: the default release build and
// the test-only build.
var tags = []string{"", "osmiatest"}

// Target is one build target and its sorted allowlist of external Go modules.
type Target struct {
	Name    string
	Pattern string
	Allowed []string
}

var targets = []Target{
	{
		Name:    "cmd/osmia",
		Pattern: "./cmd/osmia",
		Allowed: []string{
			"connectrpc.com/connect/v2",
			"github.com/aws/aws-sdk-go-v2",
			"github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream",
			"github.com/aws/aws-sdk-go-v2/config",
			"github.com/aws/aws-sdk-go-v2/credentials",
			"github.com/aws/aws-sdk-go-v2/feature/ec2/imds",
			"github.com/aws/aws-sdk-go-v2/internal/configsources",
			"github.com/aws/aws-sdk-go-v2/internal/endpoints/v2",
			"github.com/aws/aws-sdk-go-v2/internal/v4a",
			"github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding",
			"github.com/aws/aws-sdk-go-v2/service/internal/checksum",
			"github.com/aws/aws-sdk-go-v2/service/internal/presigned-url",
			"github.com/aws/aws-sdk-go-v2/service/internal/s3shared",
			"github.com/aws/aws-sdk-go-v2/service/s3",
			"github.com/aws/aws-sdk-go-v2/service/signin",
			"github.com/aws/aws-sdk-go-v2/service/sso",
			"github.com/aws/aws-sdk-go-v2/service/ssooidc",
			"github.com/aws/aws-sdk-go-v2/service/sts",
			"github.com/aws/smithy-go",
			"github.com/beorn7/perks",
			"github.com/cespare/xxhash/v2",
			"github.com/klauspost/compress",
			"github.com/munnerz/goautoneg",
			"github.com/pelletier/go-toml/v2",
			"github.com/prometheus/client_golang",
			"github.com/prometheus/client_model",
			"github.com/prometheus/common",
			"github.com/prometheus/procfs",
			"golang.org/x/sys",
			"golang.org/x/term",
			"google.golang.org/genproto",
			"google.golang.org/genproto/googleapis/rpc",
			"google.golang.org/protobuf",
		},
	},
	{
		Name:    "cmd/osmia-sdk-testserver",
		Pattern: "./cmd/osmia-sdk-testserver",
		Allowed: []string{
			"connectrpc.com/connect/v2",
			"google.golang.org/genproto",
			"google.golang.org/genproto/googleapis/rpc",
			"google.golang.org/protobuf",
		},
	},
}

// Module holds the module path reported by go list.
type Module struct {
	Path string
}

// Package holds the fields of one package reported by go list -deps -json.
type Package struct {
	ImportPath string
	Imports    []string
	Standard   bool
	Module     *Module
}

func main() {
	dir := flag.String("dir", "", "repository root directory (defaults to the current directory)")
	flag.Parse()
	if flag.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "depcheck: unexpected positional arguments")
		os.Exit(exitError)
	}
	code, err := run(*dir, targets, list, os.Stdout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "depcheck: %v\n", err)
		os.Exit(exitError)
	}
	os.Exit(code)
}

type listFunc func(dir, tag, pattern string) ([]Package, error)

func run(dir string, ts []Target, lister listFunc, w io.Writer) (int, error) {
	var findings []string
	for _, target := range ts {
		baseSeen := map[string]bool{}
		for _, tag := range tags {
			pkgs, err := lister(dir, tag, target.Pattern)
			if err != nil {
				return 0, err
			}
			for _, f := range check(target, pkgs) {
				if baseSeen[f] {
					continue
				}
				baseSeen[f] = true
				if tag != "" {
					f += " (build tag " + tag + ")"
				}
				findings = append(findings, f)
			}
		}
	}
	for _, f := range findings {
		if _, err := fmt.Fprintln(w, f); err != nil {
			return 0, err
		}
	}
	if len(findings) > 0 {
		return exitViolation, nil
	}
	return exitOK, nil
}

func list(dir, tag, pattern string) ([]Package, error) {
	args := []string{"list", "-deps", "-json=ImportPath,Imports,Standard,Module"}
	if tag != "" {
		args = append(args, "-tags", tag)
	}
	args = append(args, pattern)
	cmd := exec.Command("go", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list %s (tags %q): %w: %s", pattern, tag, err, strings.TrimSpace(stderr.String()))
	}
	var pkgs []Package
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p Package
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			return pkgs, nil
		} else if err != nil {
			return nil, fmt.Errorf("decode go list output for %s: %w", pattern, err)
		}
		pkgs = append(pkgs, p)
	}
}

// check inspects pkgs for target and returns sorted, deduplicated findings for
// cgo ("C") imports and unapproved external modules.
func check(target Target, pkgs []Package) []string {
	var findings []string
	seen := map[string]bool{}
	add := func(msg string) {
		if !seen[msg] {
			seen[msg] = true
			findings = append(findings, msg)
		}
	}
	for _, p := range pkgs {
		if p.ImportPath == "C" || (!p.Standard && slices.Contains(p.Imports, "C")) {
			add(fmt.Sprintf("%s: unapproved cgo import \"C\"", target.Name))
		}
		if p.Standard || p.Module == nil || p.Module.Path == rootModule {
			continue
		}
		modPath := p.Module.Path
		if _, ok := slices.BinarySearch(target.Allowed, modPath); !ok {
			add(fmt.Sprintf("%s: unapproved module %s", target.Name, modPath))
		}
	}
	slices.Sort(findings)
	return findings
}
