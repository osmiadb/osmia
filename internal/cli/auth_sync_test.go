package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"net/http"
	"slices"
	"strings"
	"syscall"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/types/known/structpb"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/queryprocessor/authmanifest"
)

func authSyncTestDigest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

type fakeAuthSyncDB struct {
	tokens    []*osmiav1.Row
	issuers   []*osmiav1.Row
	queryTags []string
	catalogs  []*osmiav1.ExecuteCatalogTxRequest
	catErr    error
}

func (d *fakeAuthSyncDB) Query(_ context.Context, req *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	d.queryTags = append(d.queryTags, req.GetTag())
	switch {
	case strings.Contains(req.GetSql(), "system.tokens"):
		return stream.Send(&osmiav1.QueryResponse{Rows: d.tokens})
	case strings.Contains(req.GetSql(), "system.token_issuers"):
		return stream.Send(&osmiav1.QueryResponse{Rows: d.issuers})
	default:
		return connect.NewError(connect.CodeInvalidArgument, "unexpected query")
	}
}

func (d *fakeAuthSyncDB) ExecuteCatalogTx(_ context.Context, req *osmiav1.ExecuteCatalogTxRequest) (*osmiav1.ExecuteCatalogTxResponse, error) {
	d.catalogs = append(d.catalogs, req)
	if d.catErr != nil {
		return nil, d.catErr
	}
	return &osmiav1.ExecuteCatalogTxResponse{Results: make([]*osmiav1.StepResult, len(req.GetStatements()))}, nil
}

type failTransport struct{ called bool }

func (f *failTransport) RoundTrip(*http.Request) (*http.Response, error) {
	f.called = true
	return nil, errors.New("unexpected network call")
}

func runAuthSyncCase(t *testing.T, args []string, files map[string][]byte, readErrs map[string]error, env map[string]string, rt http.RoundTripper) (clidefs.ExitCode, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := runAuthSyncWithTransport(t.Context(), args, IO{
		Stdin:  failReader{t, "stdin"},
		Stdout: &stdout,
		Stderr: &stderr,
		LookupEnv: func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		},
		ReadFile: func(path string) ([]byte, error) {
			if err, ok := readErrs[path]; ok {
				return nil, err
			}
			b, ok := files[path]
			if !ok {
				return nil, &fs.PathError{Op: "open", Path: path, Err: syscall.ENOENT}
			}
			return b, nil
		},
	}, rt)
	return code, stdout.String(), stderr.String()
}

func strVal(s string) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: s}}
}

func nullVal() *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_Null{Null: structpb.NullValue_NULL_VALUE}}
}

func arrVal(items ...string) *osmiav1.Value {
	vals := make([]*osmiav1.Value, len(items))
	for i, s := range items {
		vals[i] = strVal(s)
	}
	return &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: vals}}}
}

func TestAuthSyncRejectsBadInputsBeforeConnecting(t *testing.T) {
	const secret = "SECRET_NEVER_PRINT_888"
	valid := []byte("version = 1\n")
	files := map[string][]byte{
		"./auth.toml": valid,
		"bad.toml":    []byte("version = 1\n[[token]]\nname = \"" + secret + "\"\nrole = \"read_all\"\nsha256 = \"" + secret + "\"\n"),
		"env.toml":    []byte("version = 1\n[[token]]\nname = \"t1\"\nrole = \"read_all\"\nsha256 = { env = \"MISSING_SHA\" }\n"),
		"big.toml":    bytes.Repeat([]byte("#"), authmanifest.MaxManifestBytes+1),
	}
	readErrs := map[string]error{
		"dir": &fs.PathError{Op: "read", Path: "dir", Err: syscall.EISDIR},
	}

	// Exit 3 cases (zero network calls).
	for _, tc := range []struct {
		name string
		args []string
		env  map[string]string
		want string
	}{
		{"tenant flag", []string{"--tenant", "acme"}, nil, "--tenant"},
		{"tenant env", nil, map[string]string{"OSMIA_TENANT": "acme"}, "OSMIA_TENANT"},
		{"fence flag", []string{"--fence-token", testFenceToken}, nil, "--fence-token"},
		{"fence env", nil, map[string]string{"OSMIA_FENCE_TOKEN": testFenceToken}, "OSMIA_FENCE_TOKEN"},
		{"invalid tag flag", []string{"--tag", "Bad"}, nil, "--tag"},
		{"invalid tag env", nil, map[string]string{"OSMIA_TAG": "a..b"}, "OSMIA_TAG"},
		{"unknown flag", []string{"--bogus"}, nil, "--bogus"},
		{"positional", []string{"extra"}, nil, "extra"},
		{"empty auth", []string{"--auth", ""}, nil, "--auth"},
		{"auth dir", []string{"--auth", "dir"}, nil, "directory"},
		{"missing env", []string{"--auth", "env.toml"}, nil, "MISSING_SHA"},
		{"empty env", []string{"--auth", "env.toml"}, map[string]string{"MISSING_SHA": ""}, "MISSING_SHA"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ft := &failTransport{}
			code, stdout, stderr := runAuthSyncCase(t, tc.args, files, readErrs, tc.env, ft)
			if code != clidefs.ExitCode3 || stdout != "" || !strings.Contains(stderr, tc.want) || ft.called {
				t.Fatalf("got code=%d stdout=%q stderr=%q netCalled=%v, want exit 3 with %q and no network", code.Code(), stdout, stderr, ft.called, tc.want)
			}
		})
	}

	// Exit 1 cases (zero network calls, zero secret leaks).
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"missing file", []string{"--auth", "missing.toml"}, "missing.toml"},
		{"bad manifest", []string{"--auth", "bad.toml"}, "INVALID_VALUE"},
		{"oversize manifest", []string{"--auth", "big.toml"}, "SIZE_LIMIT_EXCEEDED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ft := &failTransport{}
			code, stdout, stderr := runAuthSyncCase(t, tc.args, files, readErrs, nil, ft)
			if code != clidefs.ExitCode1 || stdout != "" || !strings.Contains(stderr, tc.want) || strings.Contains(stderr, secret) || ft.called {
				t.Fatalf("got code=%d stdout=%q stderr=%q netCalled=%v, want exit 1 with %q and no secret/network", code.Code(), stdout, stderr, ft.called, tc.want)
			}
		})
	}
}

func TestAuthSyncRPCsNoOpDryRunAndRedaction(t *testing.T) {
	dAdmin := authSyncTestDigest("admin")
	dKeep := authSyncTestDigest("keep")
	dNew := authSyncTestDigest("new")

	db := &fakeAuthSyncDB{
		tokens: []*osmiav1.Row{
			{Values: []*osmiav1.Value{strVal("admin"), strVal("admin"), strVal(dAdmin), nullVal()}},
			{Values: []*osmiav1.Value{strVal("keep"), strVal("read_all"), strVal(dKeep), nullVal()}},
		},
		issuers: []*osmiav1.Row{
			{Values: []*osmiav1.Value{
				strVal("i_keep"), strVal("https://k.example.com"), strVal("https://k.example.com/jwks"),
				strVal("aud"), nullVal(), arrVal("read_all"), nullVal(), nullVal(), nullVal(),
			}},
		},
	}
	addr := startServer(t, &authSyncHandlerAdapter{db: db})

	dropIssuerFile := []byte("version = 1\n[[token]]\nname = \"keep\"\nrole = \"read_all\"\nsha256 = \"" + dKeep + "\"\n")
	noopFile := []byte("version = 1\n[[token]]\nname = \"keep\"\nrole = \"read_all\"\nsha256 = \"" + dKeep + "\"\n[[token_issuer]]\nname = \"i_keep\"\nissuer = \"https://k.example.com\"\njwks_url = \"https://k.example.com/jwks\"\naudience = \"aud\"\nroles = [\"read_all\"]\n")
	files := map[string][]byte{
		"drop_issuer.toml": dropIssuerFile,
		"noop.toml":        noopFile,
		"create.toml":      []byte("version = 1\n[[token]]\nname = \"keep\"\nrole = \"read_all\"\nsha256 = \"" + dKeep + "\"\n[[token]]\nname = \"new_tok\"\nrole = \"read_all\"\nsha256 = { env = \"NEW_SHA\" }\n"),
	}

	// Dry-run with changes and --tag sends tag on Queries and ExecuteCatalogTx.
	db.queryTags = nil
	code, stdout, stderr := runAuthSyncCase(t, []string{"--addr", addr, "--auth", "drop_issuer.toml", "--dry-run", "--tag", "ops.auth_sync", "--format", "json"}, files, nil, nil, nil)
	wantDry := "{\"dry_run\":true,\"tokens\":{\"created\":[],\"updated\":[],\"dropped\":[],\"unchanged\":[\"keep\"]},\"token_issuers\":{\"created\":[],\"updated\":[],\"dropped\":[\"i_keep\"],\"unchanged\":[]}}\n"
	if code != clidefs.ExitCode0 || stderr != "" || len(db.catalogs) != 1 || !db.catalogs[0].GetDryRun() {
		t.Fatalf("dry-run diff got code=%d stdout=%q stderr=%q catalogs=%d", code.Code(), stdout, stderr, len(db.catalogs))
	}
	if db.catalogs[0].GetTag() != "ops.auth_sync" || !slices.Equal(db.queryTags, []string{"ops.auth_sync", "ops.auth_sync"}) {
		t.Fatalf("auth sync tag mismatch: queryTags=%q catalogTag=%q", db.queryTags, db.catalogs[0].GetTag())
	}
	if stdout != wantDry {
		t.Fatalf("dry-run json = %q, want %q", stdout, wantDry)
	}

	// Zero-step no-op sends zero ExecuteCatalogTx RPCs even with --dry-run.
	db.catalogs = nil
	code, stdout, stderr = runAuthSyncCase(t, []string{"--addr", addr, "--auth", "noop.toml", "--dry-run", "--format", "json"}, files, nil, nil, nil)
	wantNoop := "{\"dry_run\":true,\"tokens\":{\"created\":[],\"updated\":[],\"dropped\":[],\"unchanged\":[\"keep\"]},\"token_issuers\":{\"created\":[],\"updated\":[],\"dropped\":[],\"unchanged\":[\"i_keep\"]}}\n"
	if code != clidefs.ExitCode0 || stderr != "" || len(db.catalogs) != 0 || stdout != wantNoop {
		t.Fatalf("exact no-op got code=%d stdout=%q stderr=%q catalogs=%d", code.Code(), stdout, stderr, len(db.catalogs))
	}

	// Table format and real ExecuteCatalogTx.
	db.catalogs = nil
	code, stdout, stderr = runAuthSyncCase(t, []string{"--addr", addr, "--auth", "create.toml", "--format", "table"}, files, nil, map[string]string{"NEW_SHA": dNew}, nil)
	if code != clidefs.ExitCode0 || stderr != "" || len(db.catalogs) != 1 || db.catalogs[0].GetDryRun() {
		t.Fatalf("sync got code=%d stdout=%q stderr=%q catalogs=%d", code.Code(), stdout, stderr, len(db.catalogs))
	}
	if !strings.Contains(stdout, "new_tok") || !strings.Contains(stdout, "i_keep") || strings.Contains(stdout, dNew) {
		t.Fatalf("table output unexpected: %q", stdout)
	}

	// Server error never leaks secret digest from SQL.
	ce := connect.NewError(connect.CodeFailedPrecondition, "last admin credential required")
	if det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reasons.InvalidState.Reason()}); err == nil {
		ce = ce.WithDetail(det)
	}
	db.catErr = ce
	code, stdout, stderr = runAuthSyncCase(t, []string{"--addr", addr, "--auth", "create.toml", "--format", "json"}, files, nil, map[string]string{"NEW_SHA": dNew}, nil)
	if code != clidefs.ExitCode1 || stdout != "" || !strings.Contains(stderr, "INVALID_STATE") || strings.Contains(stderr, dNew) {
		t.Fatalf("server err got code=%d stdout=%q stderr=%q", code.Code(), stdout, stderr)
	}
}

type authSyncHandlerAdapter struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	db *fakeAuthSyncDB
}

func (a *authSyncHandlerAdapter) Query(ctx context.Context, req *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	return a.db.Query(ctx, req, stream)
}

func (a *authSyncHandlerAdapter) ExecuteCatalogTx(ctx context.Context, req *osmiav1.ExecuteCatalogTxRequest) (*osmiav1.ExecuteCatalogTxResponse, error) {
	return a.db.ExecuteCatalogTx(ctx, req)
}
