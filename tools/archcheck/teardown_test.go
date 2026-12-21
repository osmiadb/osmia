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

func assertFindings(t *testing.T, got, wantSubstrings []string) {
	t.Helper()
	if len(got) != len(wantSubstrings) {
		t.Fatalf("got %d findings:\n%s\nwant %d:\n%s", len(got), strings.Join(got, "\n"), len(wantSubstrings), strings.Join(wantSubstrings, "\n"))
	}
	for _, want := range wantSubstrings {
		matched := false
		for _, g := range got {
			if strings.Contains(g, want) {
				matched = true
				break
			}
		}
		if !matched {
			t.Errorf("missing finding containing %q in:\n%s", want, strings.Join(got, "\n"))
		}
	}
}

func TestCheckTeardownFormAAndFormB(t *testing.T) {
	files := map[string]string{
		"internal/storage/kv/internal/base/join.go": `package base
import "errors"
func JoinErr(a, b error) error { return errors.Join(a, b) }
func Other(a error) error      { return a }
`,
		"internal/storage/kv/other/other.go": `package other
type ConstErr int
func (ConstErr) Error() string { return "c" }
const ErrConst ConstErr = 0
var ErrGlobal error
func JoinErr(a, b error) error { return b }
`,
		"internal/storage/kv/sample/sample.go": `package sample
import (
	"errors"
	"fmt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/other"
)
type res struct {
	err   error
	Close func() error
}
type meth struct{}
func (meth) Close() error           { return nil }
func (meth) close() (int, error)    { return 0, nil }
func (meth) Release() error         { return nil }
func (meth) release() error         { return nil }
func (meth) Sync() error            { return nil }
func (meth) Flush() error           { return nil }
func (meth) CloseNoErr()            {}
func (meth) Other() error           { return nil }
func (meth) CloseWithFlag(bool) error { return nil }
type intCloser struct{}
func (intCloser) Close() int { return 0 }
type noErrCloser struct{}
func (noErrCloser) Close() {}
func pair(a, b error) error  { return a }
func getErr() error          { return nil }
func helper(func())          {}
func forwardDecl()

func badFormA1(r meth) error {
	var err error
	if cerr := r.Close(); err == nil {
		err = cerr
		err = cerr
	}
	return err
}
func badFormA2(r meth) error {
	var err error
	if cerr := r.Release(); cerr != nil && err == nil {
		err = cerr
	}
	return err
}
func badFormA3(r meth) (int, error) {
	var v int
	var err error
	if cerr := r.Flush(); err == nil && cerr != nil {
		v, err = 0, fmt.Errorf("flush: %w", cerr)
	}
	return v, err
}
func badFormA4(r meth) error {
	var err error
	if cerr := r.Sync(); !(err != nil) {
		err = errors.Join(err, cerr)
	}
	return err
}
func badFormA5(r meth) error {
	var err error
	if _, cerr := r.close(); nil == err {
		err = cerr
	}
	return err
}
func badFormADeMorgan(r meth, a bool) error {
	var err error
	if cerr := r.Close(); !(a || err != nil) {
		err = cerr
	}
	return err
}
func badFormAElse(r meth) error {
	var err error
	if cerr := r.Close(); err != nil {
	} else {
		err = cerr
	}
	return err
}
func badFormAElseNegated(r meth, a bool) error {
	var err error
	if cerr := r.Close(); err != nil || a {
	} else {
		err = cerr
	}
	return err
}
func badFormB1(r meth) error {
	var err error
	if err == nil {
		err = r.Close()
	}
	return err
}
func badFormB2(r meth) error {
	var err error
	if err == nil {
		err = r.Sync()
	}
	return err
}
func badFormB3(r meth) error {
	var err error
	if err == nil {
		err = r.release()
	}
	return err
}
func badFormB4(r meth) error {
	var err error
	if err == nil {
		_, err = r.close()
	}
	return err
}
func badFormB5(r meth) error {
	var err error
	if err == nil {
		err = pair(r.Sync(), r.Flush())
	}
	return err
}
func badFormBMethodExpr(r meth) error {
	var err error
	if err == nil {
		err = meth.Close(r)
	}
	return err
}
func badFormBNonTeardownInit(r meth, xs []int) error {
	var err error
	if n := len(xs); err == nil && n > 0 {
		err = r.Close()
	}
	return err
}
func badFormBBlankInit(r meth) error {
	var err error
	if _ = 0; err == nil {
		err = r.Close()
	}
	return err
}
func badFormBAssignInit(r meth) error {
	var err error
	if err = r.Other(); err == nil {
		err = r.Close()
	}
	return err
}
func badFormBInnerIf(r meth) error {
	var err error
	if err == nil {
		if cerr := r.Close(); cerr != nil {
			err = cerr
		}
	}
	return err
}
func badFormBIntraLocal(r meth) error {
	var err error
	if err == nil {
		cerr := r.Close()
		err = cerr
	}
	return err
}
func badFormBOuterLocal(r meth) error {
	var err error
	cerr := r.Close()
	if err == nil {
		err = cerr
	}
	return err
}
func badFormBOuterVarSpec(r meth) error {
	var err error
	var cerr = r.Close()
	if err == nil {
		err = cerr
	}
	return err
}
func badFormBOuterIfInit(r meth) error {
	var err error
	if cerr := r.Close(); cerr != nil {
		if err == nil {
			err = cerr
		}
	}
	return err
}
func badFormBElse(r meth) error {
	var err error
	if err != nil {
	} else {
		err = r.Close()
	}
	return err
}
func badFormBElseNotEq(r meth, a bool) error {
	var err error
	if !(a && err == nil) {
	} else {
		err = r.Close()
	}
	return err
}
func badFormBSwitch(r meth) error {
	var err error
	switch {
	case err == nil:
		err = r.Close()
	}
	return err
}
func badFormBSelector(s *res, r meth) error {
	if s.err == nil {
		s.err = r.Close()
	}
	return s.err
}
func badFormBPkgVar(r meth) error {
	if other.ErrGlobal == nil {
		other.ErrGlobal = r.Close()
	}
	return other.ErrGlobal
}
func badFormBNonJoinErrors(r meth) error {
	var err error
	if err == nil {
		err = other.JoinErr(err, r.Close())
	}
	if err == nil {
		err = base.Other(r.Close())
	}
	if err == nil {
		err = errors.New(r.Close().Error())
	}
	if err == nil {
		_ = errors.Is(err, r.Close())
		err = fmt.Errorf("wrap: %s", getErr().Error())
	}
	return err
}
func okCases(r meth, f res, ic intCloser, a bool, xs []int) error {
	var err error
	err = errors.Join(err, r.Close())
	err = base.JoinErr(err, r.Release())
	if err == nil {
		err = errors.Join(err, r.Sync())
	}
	if err == nil {
		err = base.JoinErr(err, r.Flush())
	}
	if cerr := errors.Join(err, r.Close()); err == nil {
		err = cerr
	}
	if cerr := r.CloseWithFlag(err == nil); cerr != nil {
		err = errors.Join(err, cerr)
	}
	if err == nil {
		err = r.Other()
	}
	var otherErr error
	if err == nil {
		otherErr = r.Close()
	}
	_ = otherErr
	if err == nil {
		var nc noErrCloser
		nc.Close()
	}
	if err == nil {
		err = f.Close()
	}
	if err == nil {
		_ = ic.Close()
	}
	if err == nil || a {
		err = r.Close()
	}
	if a || err != nil {
		err = r.Close()
	}
	if a && err == nil {
	} else {
		err = r.Close()
	}
	if cerr := r.Close(); err != nil {
	} else {
		_ = cerr
	}
	if cerr := r.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	if err := r.Close(); err == nil {
		err = errors.New("ok")
	}
	if err := r.Close(); err != nil {
		return err
	}
	err = other.ErrConst
	if err == nil {
		err := r.Close()
		_ = err
	}
	if err == nil {
		fn := func() {
			err = r.Close()
		}
		_ = fn
	}
	if err == nil {
		err = func() error { return r.Close() }()
	}
	if cerr := r.Close(); err == nil {
		_ = func() {
			err = cerr
		}
	}
	if cerr := r.Close(); err == nil {
		err := cerr
		_ = err
	}
	switch {
	case err == nil, a:
		err = r.Close()
	}
	switch a {
	case err == nil:
		err = r.Close()
	}
	switch x := r.Close(); {
	case err == nil:
		err = x
	}
	defer helper(func() {
		var e error
		if e == nil {
			e = r.Close()
		}
	})
	_ = func() {
		fn := func() {
			var e error
			if e == nil {
				e = r.Close()
			}
		}
		_ = fn
	}
	var _, cerrOK = r.close()
	_ = cerrOK
	var _, _ = r.close()
	var _, _ = r.Close(), r.Other()
	_, _ = r.Close(), r.Other()
	switch err {
	case nil:
		_ = func() {
			var inner error
			inner = r.Close()
			_ = inner
		}
	}
	// Shadowed nil identifier is not universe nil.
	{
		var nil error
		if err == nil {
			err = r.Other()
		}
	if err == nil && nil == err {
		_ = r.Other()
	}
	if nil == err {
		err = r.Close()
	}
	_ = nil
	}
	r.CloseNoErr()
	return err
}
func okShadowedNil(r meth) error {
	var err error
	var nil error
	if err == nil && nil == nil {
		_ = nil
	}
	if err != nil {
		_ = err
	}
	_ = errors.New("x")
	_ = r.Close()
	return err
}
func controlFlowAndMisc(r meth, ch chan func(), anyVal any) error {
	var err error
	type localT int
	const localC = 1
	var _ localT = localC
	var uninit error
	_ = uninit
	var n int
	n = 1
	_ = n
	switch anyVal.(type) {
	case int:
		defer func() { err = r.Close() }()
	}
	switch x := anyVal.(type) {
	case string:
		_ = x
		go func() {
			var e error
			if e == nil {
				e = r.Sync()
			}
		}()
	}
	switch func() any {
		var e error
		if e == nil {
			e = r.Close()
		}
		return nil
	}(); anyVal.(type) {
	}
	for func() {
		var e error
		if e == nil {
			e = r.Close()
		}
	}(); false; func() {
		var e error
		if e == nil {
			e = r.Close()
		}
	}() {
	}
	select {
	case ch <- func() {
		var e error
		if e == nil {
			e = r.Flush()
		}
	}:
	case <-ch:
		for i := 0; i < 1; i++ {
			var e error
			if e == nil {
				e = r.Release()
			}
		}
	}
	for range 1 {
		label:
		if err == nil {
			err = r.Close()
		}
		_ = func() {
			if err == nil {
				return
			}
		}
		if false {
			goto label
		}
	}
	return err
}
func okReturnFuncLit(r meth) func() error {
	return func() error {
		var err error
		if err == nil {
			err = r.Close()
		}
		return err
	}
}
func okSendFuncLit(r meth, ch chan func()) {
	ch <- func() {
		var err error
		if err == nil {
			err = r.Close()
		}
	}
}
func okCondFuncLit(r meth) {
	if func() bool {
		var err error
		if err == nil {
			err = r.Close()
		}
		return true
	}() {
	}
}
func okNonVarDiscard(xs []int) {
	var _ = len(xs)
	var errs []error
	if errs == nil {
		_ = errs
	}
}
func badIndexAndAssign(errs []error, r meth) {
	if errs[0] == nil {
		errs[0] = r.Close()
	}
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
		"tools/helper/main.go": `package main
type res struct{}
func (res) Close() error { return nil }
func main() {
	var r res
	_ = r.Close()
	var _ = r.Close()
	defer r.Close()
	r.Close()
}
`,
	}

	findings, err := loadSyntheticModule(t, files)
	if err != nil {
		t.Fatalf("checkTeardownPkgs: %v", err)
	}
	wantSubstrings := []string{
		"internal/storage/kv/sample/sample.go:33: conditional overwrite drops Close",
		"internal/storage/kv/sample/sample.go:41: conditional overwrite drops Release",
		"internal/storage/kv/sample/sample.go:49: conditional overwrite drops Flush",
		"internal/storage/kv/sample/sample.go:56: conditional overwrite drops Sync",
		"internal/storage/kv/sample/sample.go:63: conditional overwrite drops close",
		"internal/storage/kv/sample/sample.go:70: conditional overwrite drops Close",
		"internal/storage/kv/sample/sample.go:77: conditional overwrite drops Close",
		"internal/storage/kv/sample/sample.go:85: conditional overwrite drops Close",
		"internal/storage/kv/sample/sample.go:93: guarded Close",
		"internal/storage/kv/sample/sample.go:100: guarded Sync",
		"internal/storage/kv/sample/sample.go:107: guarded release",
		"internal/storage/kv/sample/sample.go:114: guarded close",
		"internal/storage/kv/sample/sample.go:121: guarded Sync",
		"internal/storage/kv/sample/sample.go:128: guarded Close",
		"internal/storage/kv/sample/sample.go:135: guarded Close",
		"internal/storage/kv/sample/sample.go:142: guarded Close",
		"internal/storage/kv/sample/sample.go:149: guarded Close",
		"internal/storage/kv/sample/sample.go:156: guarded Close",
		"internal/storage/kv/sample/sample.go:165: guarded Close",
		"internal/storage/kv/sample/sample.go:174: guarded Close",
		"internal/storage/kv/sample/sample.go:182: guarded Close",
		"internal/storage/kv/sample/sample.go:190: guarded Close",
		"internal/storage/kv/sample/sample.go:198: guarded Close",
		"internal/storage/kv/sample/sample.go:206: guarded Close",
		"internal/storage/kv/sample/sample.go:214: guarded Close",
		"internal/storage/kv/sample/sample.go:221: guarded Close",
		"internal/storage/kv/sample/sample.go:227: guarded Close",
		"internal/storage/kv/sample/sample.go:234: guarded Close",
		"internal/storage/kv/sample/sample.go:237: guarded Close",
		"internal/storage/kv/sample/sample.go:240: guarded Close",
		"internal/storage/kv/sample/sample.go:337: guarded Close",
		"internal/storage/kv/sample/sample.go:343: guarded Close",
		"internal/storage/kv/sample/sample.go:350: guarded Close",
		"internal/storage/kv/sample/sample.go:358: production code discards close",
		"internal/storage/kv/sample/sample.go:359: production code discards Close",
		"internal/storage/kv/sample/sample.go:360: production code discards Close",
		"internal/storage/kv/sample/sample.go:396: production code discards Close",
		"internal/storage/kv/sample/sample.go:411: deferred direct assignment from Close overwrites outer error err",
		"internal/storage/kv/sample/sample.go:418: guarded Sync",
		"internal/storage/kv/sample/sample.go:425: guarded Close",
		"internal/storage/kv/sample/sample.go:433: guarded Close",
		"internal/storage/kv/sample/sample.go:438: guarded Close",
		"internal/storage/kv/sample/sample.go:446: guarded Flush",
		"internal/storage/kv/sample/sample.go:453: guarded Release",
		"internal/storage/kv/sample/sample.go:460: guarded Close",
		"internal/storage/kv/sample/sample.go:477: guarded Close",
		"internal/storage/kv/sample/sample.go:486: guarded Close",
		"internal/storage/kv/sample/sample.go:494: guarded Close",
		"test/sample/sample_test.go:8: conditional overwrite drops Close",
	}
	assertFindings(t, findings, wantSubstrings)
}

func TestCheckTeardownDeferAndProdDiscard(t *testing.T) {
	files := map[string]string{
		"internal/storage/kv/internal/base/join.go": `package base
import "errors"
func JoinErr(a, b error) error { return errors.Join(a, b) }
func Other(a error) error      { return a }
`,
		"internal/storage/kv/sample/sample.go": `package sample
import (
	"errors"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)
type res struct {
	err error
}
func (res) Close() error        { return nil }
func (res) close() (int, error) { return 0, nil }
func (res) Release() error      { return nil }
func (res) Sync() error         { return nil }
func (res) Flush() error        { return nil }
func (res) CloseNoErr()         {}

const ignoredConst = 1
var pkgRes res
var _ = pkgRes.Close()
var pkgFn = func() (err error) {
	defer func() {
		err = pkgRes.Close()
	}()
	return nil
}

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
func badDeferIfLocal(r res) (err error) {
	defer func() {
		if cerr := r.Close(); cerr != nil {
			err = cerr
		}
	}()
	return nil
}
func badDeferLocal(r res) (err error) {
	defer func() {
		cerr := r.Close()
		err = cerr
	}()
	return nil
}
func badDeferSelector(r *res) {
	defer func() {
		r.err = r.Close()
	}()
}
func badDeferNestedGuard(r res) (err error) {
	defer func() {
		if err == nil {
			err = r.Close()
		}
	}()
	return nil
}
func okDefer(r res) (err error) {
	var n int
	var a any
	defer func() {
		err = errors.Join(err, r.Close())
		err = base.JoinErr(err, r.Release())
		local := r.Flush()
		err = errors.Join(err, local)
		var localErr error
		localErr = r.Sync()
		err = errors.Join(err, localErr)
		n = 1
		a = r.Close()
		inner := func() {
			err = r.Close()
		}
		_ = inner
		_ = func() {
			_ = r.Other()
		}
	}()
	_ = n
	_ = a
	return nil
}
func (res) Other() error { return nil }
func badDiscard(r res) {
	_ = r.Close()
	_ = r.Release()
	_ = r.Sync()
	_ = r.Flush()
	_, _ = r.close()
	_, _ = r.Other(), r.Close()
	var _ = r.Close()
	defer r.Close()
	r.Close()
	r.CloseNoErr()
}
`,
		"internal/storage/kv/sample/sample_test.go": `package sample
import "testing"
func TestAllowedDiscardInUnitTest(t *testing.T) {
	var r res
	_ = r.Close()
	var _ = r.Close()
	defer r.Close()
	defer func() {
		_ = r.Close()
	}()
	r.Close()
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
		"cmd/tool/main.go:6: production code discards Close",
		"internal/storage/kv/sample/sample.go:18: production code discards Close",
		"internal/storage/kv/sample/sample.go:21: deferred direct assignment from Close overwrites outer error err",
		"internal/storage/kv/sample/sample.go:28: deferred direct assignment from Close overwrites outer error err",
		"internal/storage/kv/sample/sample.go:34: deferred direct assignment from close overwrites outer error err",
		"internal/storage/kv/sample/sample.go:40: deferred direct assignment from Sync overwrites outer error err",
		"internal/storage/kv/sample/sample.go:47: deferred direct assignment from Close overwrites outer error err",
		"internal/storage/kv/sample/sample.go:55: deferred direct assignment from Close overwrites outer error err",
		"internal/storage/kv/sample/sample.go:61: deferred direct assignment from Close overwrites outer error r.err",
		"internal/storage/kv/sample/sample.go:67: deferred direct assignment from Close overwrites outer error err",
		"internal/storage/kv/sample/sample.go:99: production code discards Close",
		"internal/storage/kv/sample/sample.go:100: production code discards Release",
		"internal/storage/kv/sample/sample.go:101: production code discards Sync",
		"internal/storage/kv/sample/sample.go:102: production code discards Flush",
		"internal/storage/kv/sample/sample.go:103: production code discards close",
		"internal/storage/kv/sample/sample.go:104: production code discards Close",
		"internal/storage/kv/sample/sample.go:105: production code discards Close",
		"internal/storage/kv/sample/sample.go:106: production code defers without handling Close",
		"internal/storage/kv/sample/sample.go:107: production code ignores Close",
		"internal/storage/kv/sample/sample_test.go:17: deferred direct assignment from Close overwrites outer error err",
	}
	assertFindings(t, findings, wantSubstrings)
}

func TestCheckTeardownR2(t *testing.T) {
	files := map[string]string{
		"internal/storage/kv/sample/sample.go": `package sample

import "errors"

type res struct {
	err error
}

func (res) Close() error { return nil }
func (res) CloseNoErr()  {}
func (res) Other() error { return nil }
func invoke(fn func())   { _ = fn }

func badTaintedIf(r res, c bool) error {
	var err error
	var cerr error
	if c {
		cerr = r.Close()
	}
	if err == nil {
		err = cerr
	}
	return err
}

func badTaintedIfInDefer(r res, c bool) (err error) {
	defer func() {
		var cerr error
		if c {
			cerr = r.Close()
		}
		err = cerr
	}()
	return nil
}

func badTaintedRange(rs []res) error {
	var err error
	var cerr error
	for _, r := range rs {
		cerr = r.Close()
	}
	if err == nil {
		err = cerr
	}
	return err
}

func badTaggedSwitchNil(r res) error {
	var err error
	switch err {
	case nil:
		err = r.Close()
	}
	return err
}

func badTaggedSwitchSelector(s *res, r res) error {
	switch s.err {
	case nil:
		s.err = r.Close()
	}
	return s.err
}

func badGoDiscard(r res) {
	go r.Close()
}

func badIIFEGuarded(r res) error {
	var err error
	if err == nil {
		func() {
			err = r.Close()
		}()
	}
	return err
}

func badTaintedFor(r res) error {
	var err error
	var cerr error
	for i := 0; i < 1; i++ {
		cerr = r.Close()
	}
	if err == nil {
		err = cerr
	}
	return err
}

func badTaintedSwitchCase(r res, c bool) error {
	var err error
	var cerr error
	switch c {
	case true:
		cerr = r.Close()
	}
	if err == nil {
		err = cerr
	}
	return err
}

func badTaintedTypeSwitchCase(r res, anyVal any) error {
	var err error
	var cerr error
	switch anyVal.(type) {
	case int:
		cerr = r.Close()
	}
	if err == nil {
		err = cerr
	}
	return err
}

func badTaintedIfElse(r res, c bool) error {
	var err error
	var cerr error
	if c {
	} else {
		cerr = r.Close()
	}
	if err == nil {
		err = cerr
	}
	return err
}

func badTaintedOuterIntoDefer(r res) (err error) {
	cerr := r.Close()
	defer func() {
		err = cerr
	}()
	return nil
}

func badIIFESharedTaint(r res) error {
	var err error
	var cerr error
	func() {
		cerr = r.Close()
	}()
	if err == nil {
		err = cerr
	}
	return err
}

func badIIFEArg(r res) error {
	var err error
	if err == nil {
		func(_ error) {}(func() error {
			err = r.Close()
			return nil
		}())
	}
	return err
}

func badGoIIFEArg(r res) {
	go func(_ error) {}(func() error {
		var e error
		if e == nil {
			e = r.Close()
		}
		return e
	}())
}

func badSwitchTagAndValueSpecGuards(r res) error {
	var err error
	if err == nil {
		switch func() int { err = r.Close(); return 0 }() {
		}
	}
	if err == nil {
		var _ = func() int { err = r.Close(); return 0 }()
	}
	return err
}

func okR2(r res, c bool, otherErr error) error {
	var err error
	var cerr error
	if c {
		cerr = r.Other()
	}
	if err == nil {
		err = cerr
	}
	switch err {
	case otherErr:
		err = r.Close()
	case nil, otherErr:
		err = r.Close()
	}
	switch err {
	case nil:
		err = errors.Join(err, r.Close())
	}
	switch err := r.Close(); err {
	case nil:
		err = r.Close()
	}
	{
		var nil error
		switch err {
		case nil:
			err = r.Close()
		}
		_ = nil
	}
	go r.CloseNoErr()
	go func() {
		if err := r.Close(); err != nil {
			_ = err
		}
	}()
	if err == nil {
		go func() {
			err = r.Close()
		}()
	}
	if err == nil {
		fn := func() {
			err = r.Close()
		}
		_ = fn
	}
	if err == nil {
		invoke(func() {
			err = r.Close()
		})
	}
	return err
}
`,
		"internal/storage/kv/sample/sample_test.go": `package sample

import "testing"

func TestGoCloseAllowedInTest(t *testing.T) {
	var r res
	go r.Close()
}
`,
	}

	findings, err := loadSyntheticModule(t, files)
	if err != nil {
		t.Fatalf("checkTeardownPkgs: %v", err)
	}
	wantSubstrings := []string{
		"internal/storage/kv/sample/sample.go:20: guarded Close",
		"internal/storage/kv/sample/sample.go:32: deferred direct assignment from Close overwrites outer error err",
		"internal/storage/kv/sample/sample.go:43: guarded Close",
		"internal/storage/kv/sample/sample.go:51: guarded Close",
		"internal/storage/kv/sample/sample.go:59: guarded Close",
		"internal/storage/kv/sample/sample.go:67: production code starts goroutine without handling Close",
		"internal/storage/kv/sample/sample.go:72: guarded Close",
		"internal/storage/kv/sample/sample.go:86: guarded Close",
		"internal/storage/kv/sample/sample.go:99: guarded Close",
		"internal/storage/kv/sample/sample.go:112: guarded Close",
		"internal/storage/kv/sample/sample.go:125: guarded Close",
		"internal/storage/kv/sample/sample.go:134: deferred direct assignment from Close overwrites outer error err",
		"internal/storage/kv/sample/sample.go:145: guarded Close",
		"internal/storage/kv/sample/sample.go:153: guarded Close",
		"internal/storage/kv/sample/sample.go:165: guarded Close",
		"internal/storage/kv/sample/sample.go:174: guarded Close",
		"internal/storage/kv/sample/sample.go:178: guarded Close",
	}
	assertFindings(t, findings, wantSubstrings)
}
