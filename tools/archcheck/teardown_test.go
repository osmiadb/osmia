package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func loadSyntheticModule(t *testing.T, files map[string]string) ([]string, error) {
	t.Helper()
	dir := t.TempDir()
	mod := "module " + module + "\n\ngo 1.24\n"
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(mod), 0o600); err != nil {
		t.Fatal(err)
	}
	for rel, content := range files {
		full := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	pkgs, err := loadModulePackages(dir, "")
	if err != nil {
		t.Fatalf("loadModulePackages: %v", err)
	}
	return checkTeardownPkgs(dir, pkgs)
}

func TestCheckTeardownFormAAndFormB(t *testing.T) {
	files := map[string]string{
		"internal/storage/kv/internal/base/join.go": `package base
import "errors"
func JoinErr(a, b error) error { return errors.Join(a, b) }
`,
		"internal/storage/kv/sample/sample.go": `package sample
import (
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)
type res struct{}
func (res) Close() error           { return nil }
func (res) close() (int, error)    { return 0, nil }
func (res) Release() error         { return nil }
func (res) release() error         { return nil }
func (res) Sync() error            { return nil }
func (res) Flush() error           { return nil }
func (res) CloseNoErr()            {}
func (res) Other() error           { return nil }
func (res) CloseWithFlag(bool) error { return nil }

func badFormA1(r res) error {
	var err error
	if cerr := r.Close(); err == nil {
		err = cerr
	}
	return err
}
func badFormA2(r res) error {
	var err error
	if cerr := r.Release(); cerr != nil && err == nil {
		err = cerr
	}
	return err
}
func badFormA3(r res) (int, error) {
	var v int
	var err error
	if cerr := r.Flush(); err == nil && cerr != nil {
		v, err = 0, fmt.Errorf("flush: %w", cerr)
	}
	return v, err
}
func badFormA4(r res) error {
	var err error
	if cerr := r.Sync(); !(err != nil) {
		err = errors.Join(err, cerr)
	}
	return err
}
func badFormA5(r res) error {
	var err error
	if _, cerr := r.close(); nil == err {
		err = cerr
	}
	return err
}
func badFormB1(r res) error {
	var err error
	if err == nil {
		err = r.Close()
	}
	return err
}
func badFormB2(r res) error {
	var err error
	if err == nil {
		err = r.Sync()
	}
	return err
}
func badFormB3(r res) error {
	var err error
	if err == nil {
		err = r.release()
	}
	return err
}
func badFormB4(r res) error {
	var err error
	if err == nil {
		_, err = r.close()
	}
	return err
}
func badFormB5(r res) error {
	var err error
	if err == nil {
		err = fmt.Errorf("sync: %w", r.Sync())
	}
	return err
}
func okCases(r res) error {
	var err error
	err = errors.Join(err, r.Close())
	err = base.JoinErr(err, r.Release())
	if err == nil {
		err = errors.Join(err, r.Sync())
	}
	if err == nil {
		err = base.JoinErr(err, r.Flush())
	}
	if cerr := r.CloseWithFlag(err == nil); cerr != nil {
		err = errors.Join(err, cerr)
	}
	if err == nil {
		err = r.Other()
	}
	if cerr := r.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	if err := r.Close(); err != nil {
		return err
	}
	r.CloseNoErr()
	return err
}
`,
		"test/sample/sample_test.go": `package sample_test
import "testing"
type res struct{}
func (res) Close() error { return nil }
func TestBad(t *testing.T) {
	var err error
	var r res
	if cerr := r.Close(); cerr != nil && err == nil {
		err = cerr
	}
	_ = err
}
func TestOkDiscardInTest(t *testing.T) {
	var r res
	_ = r.Close()
}
`,
	}

	findings, err := loadSyntheticModule(t, files)
	if err != nil {
		t.Fatalf("checkTeardownPkgs: %v", err)
	}
	wantSubstrings := []string{
		"internal/storage/kv/sample/sample.go:20:",
		"internal/storage/kv/sample/sample.go:27:",
		"internal/storage/kv/sample/sample.go:35:",
		"internal/storage/kv/sample/sample.go:42:",
		"internal/storage/kv/sample/sample.go:49:",
		"internal/storage/kv/sample/sample.go:56:",
		"internal/storage/kv/sample/sample.go:63:",
		"internal/storage/kv/sample/sample.go:70:",
		"internal/storage/kv/sample/sample.go:77:",
		"internal/storage/kv/sample/sample.go:84:",
		"test/sample/sample_test.go:8:",
	}
	if len(findings) != len(wantSubstrings) {
		t.Fatalf("got %d findings:\n%s\nwant %d", len(findings), strings.Join(findings, "\n"), len(wantSubstrings))
	}
	for _, want := range wantSubstrings {
		if !slicesContainsPrefix(findings, want) {
			t.Errorf("missing finding matching %q in:\n%s", want, strings.Join(findings, "\n"))
		}
	}
}

func TestCheckTeardownDeferAndProdDiscard(t *testing.T) {
	files := map[string]string{
		"internal/storage/kv/internal/base/join.go": `package base
import "errors"
func JoinErr(a, b error) error { return errors.Join(a, b) }
`,
		"internal/storage/kv/sample/sample.go": `package sample
import (
	"errors"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)
type res struct{}
func (res) Close() error        { return nil }
func (res) close() (int, error) { return 0, nil }
func (res) Release() error      { return nil }
func (res) Sync() error         { return nil }
func (res) Flush() error        { return nil }
func (res) CloseNoErr()         {}

func badDefer1(r res) (err error) {
	defer func() {
		err = r.Close()
	}()
	return nil
}
func badDefer2(r res) (err error) {
	defer func() {
		_, err = r.close()
	}()
	return nil
}
func badDefer3(r res) (err error) {
	defer func() {
		err = r.Sync()
	}()
	return nil
}
func okDefer(r res) (err error) {
	defer func() {
		err = errors.Join(err, r.Close())
		err = base.JoinErr(err, r.Release())
		local := r.Flush()
		err = errors.Join(err, local)
		var localErr error
		localErr = r.Sync()
		err = errors.Join(err, localErr)
	}()
	return nil
}
func badDiscard(r res) {
	_ = r.Close()
	_ = r.Release()
	_ = r.Sync()
	_ = r.Flush()
	_, _ = r.close()
	r.CloseNoErr()
}
`,
		"internal/storage/kv/sample/sample_test.go": `package sample
import "testing"
func TestAllowedDiscardInUnitTest(t *testing.T) {
	var r res
	_ = r.Close()
}
func TestBadDeferInUnitTest(t *testing.T) {
	func() (err error) {
		var r res
		defer func() {
			err = r.Close()
		}()
		return nil
	}()
}
`,
		"cmd/tool/main.go": `package main
type res struct{}
func (res) Close() error { return nil }
func main() {
	var r res
	_ = r.Close()
}
`,
	}

	findings, err := loadSyntheticModule(t, files)
	if err != nil {
		t.Fatalf("checkTeardownPkgs: %v", err)
	}
	wantSubstrings := []string{
		"cmd/tool/main.go:6:",
		"internal/storage/kv/sample/sample.go:16:",
		"internal/storage/kv/sample/sample.go:22:",
		"internal/storage/kv/sample/sample.go:28:",
		"internal/storage/kv/sample/sample.go:45:",
		"internal/storage/kv/sample/sample.go:46:",
		"internal/storage/kv/sample/sample.go:47:",
		"internal/storage/kv/sample/sample.go:48:",
		"internal/storage/kv/sample/sample.go:49:",
		"internal/storage/kv/sample/sample_test.go:11:",
	}
	if len(findings) != len(wantSubstrings) {
		t.Fatalf("got %d findings:\n%s\nwant %d", len(findings), strings.Join(findings, "\n"), len(wantSubstrings))
	}
	for _, want := range wantSubstrings {
		if !slicesContainsPrefix(findings, want) {
			t.Errorf("missing finding matching %q in:\n%s", want, strings.Join(findings, "\n"))
		}
	}
}

func slicesContainsPrefix(xs []string, prefix string) bool {
	for _, x := range xs {
		if strings.HasPrefix(x, prefix) {
			return true
		}
	}
	return false
}
