package cli

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"syscall"
	"time"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authmanifest"
)

const (
	authSyncName        = "osmia auth sync"
	defaultAuthManifest = "./auth.toml"
)

// authSyncOptions are the common options accepted by osmia auth sync.
// It rejects --tenant and --fence-token (and their environment variables)
// because catalog synchronization is instance-wide.
var authSyncOptions = []clidefs.Option{
	clidefs.OptionAddr,
	clidefs.OptionToken,
	clidefs.OptionTag,
	clidefs.OptionTlsCa,
	clidefs.OptionInsecure,
	clidefs.OptionFormat,
}

type authSyncOutput struct {
	DryRun       bool                     `json:"dry_run"`
	Tokens       authmanifest.DiffSummary `json:"tokens"`
	TokenIssuers authmanifest.DiffSummary `json:"token_issuers"`
}

// runAuthSync runs osmia auth sync. It parses, statically validates, and
// resolves auth.toml before opening any network connection, reads live
// system.tokens and system.token_issuers, and applies any diff in one
// ExecuteCatalogTx.
func runAuthSync(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	return runAuthSyncWithTransport(ctx, args, sys, nil)
}

func runAuthSyncWithTransport(ctx context.Context, args []string, sys IO, rt http.RoundTripper) clidefs.ExitCode {
	authPath := defaultAuthManifest
	var hasAuth, hasDryRun bool
	var dryRunRaw string
	own := []commandFlag{
		{name: "--auth", value: &authPath, set: &hasAuth},
		{name: "--dry-run", value: &dryRunRaw, set: &hasDryRun, boolean: true},
	}
	po, _, err := parseCommandOptions(clidefs.CommandAuthSync, args, own, authSyncOptions, sys.LookupEnv)
	if errors.Is(err, errHelp) {
		if werr := writeAuthSyncHelp(sys.Stdout); werr != nil {
			return fail(sys, authSyncName, werr)
		}
		return clidefs.ExitCode0
	}
	var opts remoteOptions
	if err == nil {
		opts, err = buildRemoteOptions(po, sys.StdoutTerminal, tagSend)
	}
	if err == nil && hasAuth && authPath == "" {
		err = usagef("the flag --auth must not be empty")
	}
	if err != nil {
		return fail(sys, authSyncName, err)
	}
	dryRun := hasDryRun && dryRunRaw == "true"

	resolved, exitCode := loadAuthManifest(authPath, sys)
	if exitCode != clidefs.ExitCode0 {
		return exitCode
	}

	db, closeIdle, err := newDatabaseClientWithTransport(opts, sys.ReadFile, rt)
	if err != nil {
		return fail(sys, authSyncName, err)
	}
	defer closeIdle()

	tag := opts.tagString()
	liveTokens, err := queryLiveTokens(ctx, db, tag)
	if err != nil {
		return fail(sys, authSyncName, err)
	}
	liveIssuers, err := queryLiveIssuers(ctx, db, tag)
	if err != nil {
		return fail(sys, authSyncName, err)
	}

	plan := authmanifest.PlanSync(resolved, liveTokens, liveIssuers)
	if len(plan.Statements) > 0 {
		stmts := make([]*osmiav1.SqlStep, len(plan.Statements))
		for i, stmt := range plan.Statements {
			stmts[i] = &osmiav1.SqlStep{Sql: stmt.Raw()}
		}
		if _, err := db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{
			Statements: stmts,
			DryRun:     dryRun,
			Tag:        tag,
		}); err != nil {
			return fail(sys, authSyncName, rpcError("", err))
		}
	}

	if err := writeAuthSyncOutput(sys.Stdout, opts.format, authSyncOutput{
		DryRun:       dryRun,
		Tokens:       plan.Tokens,
		TokenIssuers: plan.TokenIssuers,
	}); err != nil {
		return fail(sys, authSyncName, err)
	}
	return clidefs.ExitCode0
}

func loadAuthManifest(path string, sys IO) (authmanifest.ResolvedManifest, clidefs.ExitCode) {
	if sys.ReadFile == nil {
		return authmanifest.ResolvedManifest{}, fail(sys, authSyncName, fmt.Errorf("read auth manifest %s: file reader is unavailable", path))
	}
	data, err := sys.ReadFile(path)
	if err != nil {
		if errors.Is(err, syscall.EISDIR) {
			return authmanifest.ResolvedManifest{}, fail(sys, authSyncName, usagef("--auth takes one file, not a directory: %s", path))
		}
		return authmanifest.ResolvedManifest{}, fail(sys, authSyncName, fmt.Errorf("read auth manifest %s: %w", path, err))
	}
	manifest, diags := authmanifest.Parse(data)
	if len(diags) > 0 {
		writeManifestDiagnostics(sys.Stderr, path, diags)
		return authmanifest.ResolvedManifest{}, clidefs.ExitCode1
	}
	if diags = authmanifest.ValidateStatic(manifest, opt.None[authmanifest.StaticSchema]()); len(diags) > 0 {
		writeManifestDiagnostics(sys.Stderr, path, diags)
		return authmanifest.ResolvedManifest{}, clidefs.ExitCode1
	}
	resolved, err := authmanifest.Resolve(manifest, sys.LookupEnv)
	if err != nil {
		if missing, ok := errors.AsType[*authmanifest.MissingEnvError](err); ok {
			return authmanifest.ResolvedManifest{}, fail(sys, authSyncName, usagef("%v", missing))
		}
		if verr, ok := errors.AsType[*authmanifest.ValidationError](err); ok {
			writeManifestDiagnostics(sys.Stderr, path, verr.Diagnostics)
			return authmanifest.ResolvedManifest{}, clidefs.ExitCode1
		}
		return authmanifest.ResolvedManifest{}, fail(sys, authSyncName, err)
	}
	return resolved, clidefs.ExitCode0
}

func writeManifestDiagnostics(w io.Writer, path string, diags []authmanifest.Diagnostic) {
	for _, d := range diags {
		var b strings.Builder
		fmt.Fprintf(&b, "%s: %s:%d:%d", authSyncName, path, d.Span.Line, d.Span.Column)
		if kind := d.Kind.String(); kind != "" {
			b.WriteByte(' ')
			b.WriteString(kind)
			if name, ok := d.Name.Get(); ok {
				b.WriteByte(' ')
				b.WriteString(name.String())
			}
		}
		fmt.Fprintf(&b, ": %s: %s\n", d.Reason.Reason(), d.Message.String())
		if _, err := io.WriteString(w, b.String()); err != nil {
			return
		}
	}
}

func queryLiveRows(ctx context.Context, db osmiav1connect.DatabaseServiceClient, tag, what, sql string, handle func([]*osmiav1.Value) error) error {
	stream, err := db.Query(ctx, &osmiav1.QueryRequest{Sql: sql, Tag: tag})
	if err != nil {
		return fmt.Errorf("%s: %w", what, rpcError("", err))
	}
	for {
		resp, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return fmt.Errorf("%s: %w", what, errors.Join(rpcError("", rerr), stream.Close()))
		}
		for _, rw := range resp.GetRows() {
			if err := handle(rw.GetValues()); err != nil {
				return errors.Join(err, stream.Close())
			}
		}
	}
	if err := stream.Close(); err != nil {
		return fmt.Errorf("%s: %w", what, rpcError("", err))
	}
	return nil
}

func queryLiveTokens(ctx context.Context, db osmiav1connect.DatabaseServiceClient, tag string) ([]authmanifest.LiveToken, error) {
	const sql = "SELECT name, role_name, sha256, expires_at FROM system.tokens"
	var out []authmanifest.LiveToken
	err := queryLiveRows(ctx, db, tag, "query system.tokens", sql, func(vals []*osmiav1.Value) error {
		if len(vals) != 4 {
			return errors.New("system.tokens returned a row with an unexpected number of columns")
		}
		name, ok := rowStringValue(vals[0])
		if !ok {
			return errors.New("system.tokens row has a non-string name")
		}
		role, ok := rowStringValue(vals[1])
		if !ok {
			return errors.New("system.tokens row has a non-string role_name")
		}
		digest, ok := rowStringValue(vals[2])
		if !ok {
			return errors.New("system.tokens row has a non-string sha256")
		}
		exp, ok := optTimestampValue(vals[3])
		if !ok {
			return errors.New("system.tokens row has an invalid expires_at value")
		}
		lt, err := authmanifest.ParseLiveToken(name, role, digest, exp)
		if err != nil {
			return err
		}
		out = append(out, lt)
		return nil
	})
	return out, err
}

func queryLiveIssuers(ctx context.Context, db osmiav1connect.DatabaseServiceClient, tag string) ([]authmanifest.LiveTokenIssuer, error) {
	const sql = "SELECT name, issuer, jwks_url, audience, subject, roles, role_claim, tenant_type, tenant_claim FROM system.token_issuers"
	var out []authmanifest.LiveTokenIssuer
	err := queryLiveRows(ctx, db, tag, "query system.token_issuers", sql, func(vals []*osmiav1.Value) error {
		if len(vals) != 9 {
			return errors.New("system.token_issuers returned a row with an unexpected number of columns")
		}
		name, ok := rowStringValue(vals[0])
		if !ok {
			return errors.New("system.token_issuers row has a non-string name")
		}
		issuer, ok := rowStringValue(vals[1])
		if !ok {
			return errors.New("system.token_issuers row has a non-string issuer")
		}
		jwksURL, ok := rowStringValue(vals[2])
		if !ok {
			return errors.New("system.token_issuers row has a non-string jwks_url")
		}
		audience, ok := rowStringValue(vals[3])
		if !ok {
			return errors.New("system.token_issuers row has a non-string audience")
		}
		subject, ok := optStringValue(vals[4])
		if !ok {
			return errors.New("system.token_issuers row has an invalid subject value")
		}
		roles, ok := stringArrayValue(vals[5])
		if !ok {
			return errors.New("system.token_issuers row has an invalid roles value")
		}
		roleClaim, ok := optStringValue(vals[6])
		if !ok {
			return errors.New("system.token_issuers row has an invalid role_claim value")
		}
		tenantType, ok := optStringValue(vals[7])
		if !ok {
			return errors.New("system.token_issuers row has an invalid tenant_type value")
		}
		tenantClaim, ok := optStringValue(vals[8])
		if !ok {
			return errors.New("system.token_issuers row has an invalid tenant_claim value")
		}
		li, err := authmanifest.ParseLiveTokenIssuer(name, issuer, jwksURL, audience, subject, roles, roleClaim, tenantType, tenantClaim)
		if err != nil {
			return err
		}
		out = append(out, li)
		return nil
	})
	return out, err
}

func isNullValue(v *osmiav1.Value) bool {
	if v == nil || v.GetKind() == nil {
		return true
	}
	_, ok := v.GetKind().(*osmiav1.Value_Null)
	return ok
}

func rowStringValue(v *osmiav1.Value) (string, bool) {
	if v == nil {
		return "", false
	}
	sv, ok := v.GetKind().(*osmiav1.Value_StringValue)
	if !ok {
		return "", false
	}
	return sv.StringValue, true
}

func optStringValue(v *osmiav1.Value) (opt.Val[string], bool) {
	if isNullValue(v) {
		return opt.None[string](), true
	}
	s, ok := rowStringValue(v)
	if !ok {
		return opt.None[string](), false
	}
	return opt.Some(s), true
}

func stringArrayValue(v *osmiav1.Value) ([]string, bool) {
	if v == nil {
		return nil, false
	}
	av, ok := v.GetKind().(*osmiav1.Value_ArrayValue)
	if !ok || av.ArrayValue == nil {
		return nil, false
	}
	out := make([]string, 0, len(av.ArrayValue.GetValues()))
	for _, elem := range av.ArrayValue.GetValues() {
		s, ok := rowStringValue(elem)
		if !ok {
			return nil, false
		}
		out = append(out, s)
	}
	return out, true
}

func optTimestampValue(v *osmiav1.Value) (opt.Val[time.Time], bool) {
	if isNullValue(v) {
		return opt.None[time.Time](), true
	}
	tv, ok := v.GetKind().(*osmiav1.Value_TimestampValue)
	if !ok || tv.TimestampValue == nil {
		return opt.None[time.Time](), false
	}
	return opt.Some(tv.TimestampValue.AsTime()), true
}

func writeAuthSyncOutput(w io.Writer, format string, out authSyncOutput) error {
	if format == formatJSON {
		b, err := json.Marshal(out)
		if err != nil {
			return err
		}
		b = append(b, '\n')
		_, err = w.Write(b)
		return err
	}
	t := &tableWriter{w: w}
	cols := []*osmiav1.Column{
		{Name: "kind", Type: "STRING"},
		{Name: "action", Type: "STRING"},
		{Name: "name", Type: "STRING"},
	}
	if out.DryRun {
		cols = append([]*osmiav1.Column{{Name: "dry_run", Type: "BOOL"}}, cols...)
	}
	if err := t.columns(cols); err != nil {
		return err
	}
	writeBucket := func(kind string, d authmanifest.DiffSummary) error {
		buckets := []struct {
			action string
			names  []string
		}{
			{"created", d.Created},
			{"updated", d.Updated},
			{"dropped", d.Dropped},
			{"unchanged", d.Unchanged},
		}
		for _, b := range buckets {
			for _, n := range b.names {
				vals := []*osmiav1.Value{
					{Kind: &osmiav1.Value_StringValue{StringValue: kind}},
					{Kind: &osmiav1.Value_StringValue{StringValue: b.action}},
					{Kind: &osmiav1.Value_StringValue{StringValue: n}},
				}
				if out.DryRun {
					vals = append([]*osmiav1.Value{{Kind: &osmiav1.Value_BoolValue{BoolValue: true}}}, vals...)
				}
				if err := t.row(vals); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := writeBucket("token", out.Tokens); err != nil {
		return err
	}
	if err := writeBucket("token_issuer", out.TokenIssuers); err != nil {
		return err
	}
	return t.end()
}

func writeAuthSyncHelp(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: %s [flags]\n\n%s.\nValidates and resolves the manifest before opening a network connection, and refuses --tenant and --fence-token.\n\nFlags:\n", authSyncName, clidefs.CommandAuthSync.Description())
	fmt.Fprintf(&b, "  --auth <file>         Path to a single auth.toml manifest (default: %s)\n", defaultAuthManifest)
	b.WriteString("  --dry-run             Run ExecuteCatalogTx with dry_run = true and commit nothing\n")
	b.WriteString("  --help, -h            Show this help message\n")
	writeCommonOptions(&b, clidefs.CommandAuthSync)
	_, err := io.WriteString(w, b.String())
	return err
}
