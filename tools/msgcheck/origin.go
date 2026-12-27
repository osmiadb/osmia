package main

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// namedTypes are the types that may implement dberr.Named, by their package
// and their name, with the field from which their IdentName takes the name.
// Each entry is audited: every value of the type that its own package makes
// holds in that field only a name that errors and logs may hold.
//
// The tokens of the generated lists hold only the unexported index i of
// their entry, and IdentName returns the name of that entry of the list.
//
// The non-generated types are audited as follows:
//   - commitrequest.PendingCategory: uint8 enum whose IdentName returns only
//     the four constant pendingCategory values or "".
//   - fencetoken.FenceID: unexported [16]byte whose IdentName formats only a
//     canonical lowercase UUID string.
//   - ids.DatabaseID: unexported [16]byte whose IdentName formats only a
//     canonical lowercase UUID string.
//   - ids.HistoryID: unexported [16]byte whose IdentName formats only 32
//     lowercase hexadecimal characters.
//   - ids.JobID: unexported [16]byte whose IdentName formats only a
//     canonical lowercase UUID string.
//   - ids.QueryID: unexported [16]byte whose IdentName formats only a
//     canonical lowercase UUID string.
//   - ids.WatchID: unexported [16]byte whose IdentName formats only a
//     canonical lowercase UUID string.
//   - ids.Tag: unexported string field validated only by ParseTag and
//     ParseOptionalTag enforcing 1..16 dot-separated segments of [a-z0-9_-]
//     totaling at most 255 bytes.
//   - backupfmt.ObjectKey: unexported string field constructed only by
//     MarkerKey, WatermarksKey, ObjectBlobKey, BaseManifestKey,
//     WalSegmentKey, FirstItemKey, ItemKey, CommitKey, WALKey, and FileKey (and
//     ParseObjectKey, which strictly validates and delegates to those
//     constructors) from validated shard IDs, writer IDs, history IDs,
//     digests, LSNs, indices, sequences, and generations.
//   - backupfmt.WriterID: unexported string field constructed only by
//     ParseWriterID after enforcing 1..128 bytes of [a-zA-Z0-9_.-] with no
//     ".", "..", or ".." substring.
//   - shardmap.ShardName: unexported string field constructed only by
//     ShardNameOf after IsValidShardID.
//   - logging.TraceIDName: unexported s field constructed only in
//     TraceIDMsg after verifying 32 non-zero lowercase hexadecimal digits.
//   - node.adminTokenPath: unexported struct constructed only inside
//     BootstrapAdmin from filepath.Join(n.o.Dir, AdminTokenFileName), holding
//     only the token file location and never the token value.
//   - config.NodeAddr: unexported string field constructed only by
//     ParseNodeAddr after netip.ParseAddrPort with no IPv6 zone identifier,
//     storing canonical ap.String().
//   - outboxkey.TargetIdent: unexported string field constructed only by
//     ParseTargetIdent after enforcing 1..63 bytes of [a-z_][a-z0-9_]*.
//   - access.headerName: unexported struct and constructor enforcing
//     1..headerNameMaxBytes of [a-z0-9_-].
//   - authz.AuditSubject: unexported s field constructed only by
//     (authz.Subject).ForAudit, whose calls are restricted below to
//     internal/queryprocessor so JWT subjects reach no non-audit log or error.
//   - authz.{RoleName,TokenName,IssuerName}: unexported s field validated
//     only by ParseRoleName, ParseTokenName, ParseIssuerName (via
//     types.CheckName), or built-in role constructors.
//   - authmanifest.EnvVarName: unexported s field validated solely by
//     ParseEnvVarName enforcing ^[A-Z_][A-Z0-9_]*$.
//   - catalog.ObjectKind: uint8 enum whose IdentName returns only constant
//     object kind words.
//   - catalog.{Check,Column,Link,PrimaryKey,Unique}: Name holds only catalog
//     member names checked at definition time or decoded from committed
//     descriptors.
//   - syntax.{Ident,ObjectName,Param}: Name holds only text parsed from a
//     name position of SQL (never a literal data value), and no code parses
//     SQL built from a data value.
//   - syntax.NormalizedSQL: unexported s field constructed only by
//     NormalizeAuditDDL and StatementShape in shape.go after secret redaction
//     and UTF-8-safe truncation to at most MaxNormalizedSQLBytes bytes.
//   - types.Kind: uint8 enum whose IdentName returns only constant type names.
//   - types.Type: immutable after construction; Fields returns a clone,
//     StructOf validates field names, and NominalOf validates target names
//     with CheckName.
//   - types.ValidName: constructed only by ParseName and ParseOutputName,
//     whose use is restricted below to name-validating packages and tests.
//   - types.namePrefix: unexported struct constructed only by checkName,
//     holding at most NameMaxBytes bytes of valid UTF-8 from the start of a
//     rejected name.
//   - tenant.Key: unexported fields holding only validated tenant IDs
//     (1..128 bytes of [a-zA-Z0-9._:-]); has no String method.
//   - version.Version: unexported string field populated only by Current
//     from link-time or module build metadata.
var namedTypes = map[pkgType]string{
	{moduleInternal + "gen/defs/functions", "Function"}:             "i",
	{moduleInternal + "gen/defs/keys", "Kind"}:                      "i",
	{moduleInternal + "gen/defs/operators", "Operator"}:             "i",
	{moduleInternal + "gen/defs/reasons", "Error"}:                  "i",
	{moduleInternal + "gen/defs/sqltypes", "Type"}:                  "i",
	{moduleInternal + "gen/defs/statements", "Class"}:               "i",
	{moduleInternal + "gen/defs/statements", "Kind"}:                "i",
	{moduleInternal + "gen/defs/systemviews", "View"}:               "i",
	{moduleInternal + "commitrequest", "PendingCategory"}:           "",
	{moduleInternal + "fencetoken", "FenceID"}:                      "b",
	{moduleInternal + "format/ids", "DatabaseID"}:                   "b",
	{moduleInternal + "format/ids", "HistoryID"}:                    "b",
	{moduleInternal + "format/ids", "JobID"}:                        "b",
	{moduleInternal + "format/ids", "QueryID"}:                      "b",
	{moduleInternal + "format/ids", "WatchID"}:                      "b",
	{moduleInternal + "format/ids", "Tag"}:                          "s",
	{moduleInternal + "format/backupfmt", "ObjectKey"}:              "s",
	{moduleInternal + "format/backupfmt", "WriterID"}:               "s",
	{moduleInternal + "format/shardmap", "ShardName"}:               "s",
	{moduleInternal + "format/keyspace/outboxkey", "TargetIdent"}:   "s",
	{moduleInternal + "logging", "TraceIDName"}:                     "s",
	{moduleInternal + "node", "adminTokenPath"}:                     "path",
	{moduleInternal + "process/config", "NodeAddr"}:                 "s",
	{moduleInternal + "queryprocessor/access/codec", "headerName"}:  "s",
	{moduleInternal + "queryprocessor/authz", "AuditSubject"}:       "s",
	{moduleInternal + "queryprocessor/authz", "IssuerName"}:         "s",
	{moduleInternal + "queryprocessor/authz", "RoleName"}:           "s",
	{moduleInternal + "queryprocessor/authz", "TokenName"}:          "s",
	{moduleInternal + "queryprocessor/authmanifest", "EnvVarName"}:  "s",
	{moduleInternal + "queryprocessor/catalog", "Check"}:            "Name",
	{moduleInternal + "queryprocessor/catalog", "Column"}:           "Name",
	{moduleInternal + "queryprocessor/catalog", "Link"}:             "Name",
	{moduleInternal + "queryprocessor/catalog", "ObjectKind"}:       "",
	{moduleInternal + "queryprocessor/catalog", "PrimaryKey"}:       "Name",
	{moduleInternal + "queryprocessor/catalog", "Unique"}:           "Name",
	{moduleInternal + "queryprocessor/sql/syntax", "Ident"}:         "Name",
	{moduleInternal + "queryprocessor/sql/syntax", "NormalizedSQL"}: "s",
	{moduleInternal + "queryprocessor/sql/syntax", "ObjectName"}:    "Name",
	{moduleInternal + "queryprocessor/sql/syntax", "Param"}:         "Name",
	{moduleInternal + "queryprocessor/types", "Kind"}:               "",
	{moduleInternal + "queryprocessor/types", "Type"}:               "kind",
	{moduleInternal + "queryprocessor/types", "ValidName"}:          "s",
	{moduleInternal + "queryprocessor/types", "namePrefix"}:         "s",
	{moduleInternal + "queryprocessor/types/tenant", "Key"}:         "id",
	{moduleInternal + "version", "Version"}:                         "s",
}

// validNameCallers are the non-test packages allowed to reference
// types.ParseName or types.ParseOutputName. Packages under test/ are also
// allowed.
var validNameCallers = map[string]bool{
	typesPkg: true,
	moduleInternal + "queryprocessor/types/tenant": true,
	catalogPkg:                  true,
	moduleInternal + "delivery": true,
	moduleInternal + "queryprocessor/sql/bind":     true,
	moduleInternal + "queryprocessor/ddl":          true,
	moduleInternal + "queryprocessor/authmanifest": true,
	moduleInternal + "server":                      true,
}

// fenceIDCallers are the non-test packages allowed to reference
// fencetoken.NewFenceID. Packages under test/ are also allowed.
var fenceIDCallers = map[string]bool{
	moduleInternal + "node":                    true,
	moduleInternal + "queryprocessor":          true,
	moduleInternal + "queryprocessor/sql/exec": true,
}

// targetIdentCallers are the non-test packages allowed to reference
// outboxkey.ParseTargetIdent. Packages under test/ are also allowed.
var targetIdentCallers = map[string]bool{
	moduleInternal + "outbox": true,
}

// auditSubjectCallers are the non-test packages allowed to reference
// (authz.Subject).ForAudit.
var auditSubjectCallers = map[string]bool{
	moduleInternal + "queryprocessor": true,
}

// The messages of the findings of the origins of names.
const (
	notNamed             = "the type implements dberr.Named, which only the types of the audited list of tools/msgcheck do, because the name that its IdentName returns goes into errors and log lines"
	notOrigin            = "a value of a type that implements dberr.Named is made only in its own package, because a composite literal, a conversion, or a write of its name field outside that package can put any string into the name"
	notValidNameScope    = "types.ParseName and types.ParseOutputName may be used only in name-validating packages (types, types/tenant, catalog, delivery, sql/bind, ddl, authmanifest, server) and tests, because forging a ValidName from a data value would bypass msgcheck"
	notFenceIDScope      = "fencetoken.NewFenceID may be used only in audited fence-record packages (node, queryprocessor, sql/exec) and tests, because wrapping arbitrary 16-byte values as a FenceID would bypass msgcheck"
	notTargetIdentScope  = "outboxkey.ParseTargetIdent may be used only in internal/outbox and tests, because parsing arbitrary strings as a TargetIdent would bypass msgcheck"
	notAuditSubjectScope = "(authz.Subject).ForAudit may be used only in internal/queryprocessor, because unredacted JWT subjects may reach only audit events"
)

// checkOrigins reports each type of the package outside named whose method
// set has IdentName, and so implements dberr.Named, also through an embedded
// field. Outside the package of a type of named, and outside internal/gen, it
// reports each composite literal with an element of the type, of a type
// parameter, or of a pointer to one of them, each conversion that forges
// reports, and each write of the field that its IdentName returns, or each
// address of that field. No //msgcheck:allow silences these reports.
// It does not check test files.
func checkOrigins(pass *analysis.Pass, named map[pkgType]string) {
	gen := strings.HasPrefix(pass.Pkg.Path(), moduleInternal+"gen/")
	// guarded reports whether t is a type of named that another package
	// declares, or a pointer to one.
	guarded := func(t types.Type) bool {
		k, ok := namedKey(t)
		if !ok || k.pkg == pass.Pkg.Path() {
			return false
		}
		_, ok = named[k]
		return ok
	}
	// nameField reports whether e selects the field that IdentName of a type
	// of named that another package declares returns.
	nameField := func(e ast.Expr) bool {
		sel, ok := ast.Unparen(e).(*ast.SelectorExpr)
		if !ok {
			return false
		}
		s := pass.TypesInfo.Selections[sel]
		if s == nil || s.Kind() != types.FieldVal || s.Obj().Pkg() == nil || s.Obj().Pkg() == pass.Pkg {
			return false
		}
		for k, field := range named {
			if k.pkg != s.Obj().Pkg().Path() || field != s.Obj().Name() {
				continue
			}
			tn, ok := s.Obj().Pkg().Scope().Lookup(k.name).(*types.TypeName)
			if !ok {
				continue
			}
			if st, ok := tn.Type().Underlying().(*types.Struct); ok {
				for f := range st.Fields() {
					if f == s.Obj() {
						return true
					}
				}
			}
		}
		return false
	}
	isTestPkg := strings.HasPrefix(pass.Pkg.Path(), "github.com/osmiadb/osmia/test/")
	allowValidName := validNameCallers[pass.Pkg.Path()] || isTestPkg
	allowFenceID := fenceIDCallers[pass.Pkg.Path()] || pass.Pkg.Path() == fencetokenPkg || isTestPkg
	allowTargetIdent := targetIdentCallers[pass.Pkg.Path()] || pass.Pkg.Path() == outboxkeyPkg || isTestPkg
	allowAuditSubject := auditSubjectCallers[pass.Pkg.Path()]
	for _, f := range pass.Files {
		if isTestFile(pass, f.Pos()) {
			continue
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if ts, ok := n.(*ast.TypeSpec); ok {
				checkNamed(pass, named, ts)
				return true
			}
			if id, ok := n.(*ast.Ident); ok {
				if fn, ok := pass.TypesInfo.Uses[id].(*types.Func); ok && fn.Pkg() != nil {
					switch {
					case !allowValidName && fn.Pkg().Path() == typesPkg && (fn.Name() == "ParseName" || fn.Name() == "ParseOutputName"):
						pass.Reportf(id.Pos(), "%s", notValidNameScope)
					case !allowFenceID && fn.Pkg().Path() == fencetokenPkg && fn.Name() == "NewFenceID":
						pass.Reportf(id.Pos(), "%s", notFenceIDScope)
					case !allowTargetIdent && fn.Pkg().Path() == outboxkeyPkg && fn.Name() == "ParseTargetIdent":
						pass.Reportf(id.Pos(), "%s", notTargetIdentScope)
					case !allowAuditSubject && isMethod(fn, authzPkg, "Subject", "ForAudit"):
						pass.Reportf(id.Pos(), "%s", notAuditSubjectScope)
					}
				}
			}
			if gen {
				return true
			}
			switch n := n.(type) {
			case *ast.CompositeLit:
				// T{} is the zero value, as var x T is, and holds no text.
				if e := elem(pass.TypesInfo.TypeOf(n)); len(n.Elts) > 0 && (guarded(e) || isTypeParam(e)) {
					pass.Reportf(n.Pos(), "%s", notOrigin)
				}
			case *ast.CallExpr:
				if tv, ok := pass.TypesInfo.Types[n.Fun]; ok && tv.IsType() && len(n.Args) == 1 && forges(guarded, tv.Type, pass.TypesInfo.TypeOf(n.Args[0])) {
					pass.Reportf(n.Pos(), "%s", notOrigin)
				}
			case *ast.AssignStmt:
				if n.Tok != token.DEFINE {
					for _, l := range n.Lhs {
						if nameField(l) {
							pass.Reportf(l.Pos(), "%s", notOrigin)
						}
					}
				}
			case *ast.RangeStmt:
				if n.Tok == token.ASSIGN {
					for _, l := range []ast.Expr{n.Key, n.Value} {
						if l != nil && nameField(l) {
							pass.Reportf(l.Pos(), "%s", notOrigin)
						}
					}
				}
			case *ast.IncDecStmt:
				if nameField(n.X) {
					pass.Reportf(n.X.Pos(), "%s", notOrigin)
				}
			case *ast.UnaryExpr:
				if n.Op == token.AND && nameField(n.X) {
					pass.Reportf(n.X.Pos(), "%s", notOrigin)
				}
			}
			return true
		})
	}
}

// forges reports whether a conversion of a value of the type from to the
// type to can make a value of a guarded type, or a pointer through which a
// write can change one. Such a conversion is one to a guarded type, to a type
// parameter or a pointer to one, which an instance can make a guarded type,
// to a pointer from a pointer to a guarded type, or one from or to
// unsafe.Pointer, which can make any type from any other.
func forges(guarded func(types.Type) bool, to, from types.Type) bool {
	to, from = types.Unalias(to), types.Unalias(from)
	if guarded(to) || guarded(elem(to)) || isTypeParam(to) || isTypeParam(elem(to)) {
		return true
	}
	if isUnsafePointer(from) || isUnsafePointer(to) {
		return true
	}
	if _, ok := to.Underlying().(*types.Pointer); !ok {
		return false
	}
	for _, t := range terms(from) {
		if p, ok := t.Underlying().(*types.Pointer); ok && guarded(p.Elem()) {
			return true
		}
	}
	return false
}

// terms returns the types of the terms of the constraint of t when t is a
// type parameter, also of the interfaces that the constraint embeds or that
// a union holds, and t itself otherwise.
func terms(t types.Type) []types.Type {
	tp, ok := types.Unalias(t).(*types.TypeParam)
	if !ok {
		return []types.Type{t}
	}
	var ts []types.Type
	var walk func(i *types.Interface)
	walk = func(i *types.Interface) {
		for e := range i.EmbeddedTypes() {
			switch u := e.Underlying().(type) {
			case *types.Union:
				for term := range u.Terms() {
					if i, ok := term.Type().Underlying().(*types.Interface); ok {
						walk(i)
					} else {
						ts = append(ts, term.Type())
					}
				}
			case *types.Interface:
				walk(u)
			default:
				ts = append(ts, e)
			}
		}
	}
	walk(tp.Constraint().Underlying().(*types.Interface))
	return ts
}

func isTypeParam(t types.Type) bool {
	_, ok := types.Unalias(t).(*types.TypeParam)
	return ok
}

// elem returns the type that t points to when t is a pointer type, and t
// itself otherwise.
func elem(t types.Type) types.Type {
	if p, ok := t.Underlying().(*types.Pointer); ok {
		return p.Elem()
	}
	return t
}

// isUnsafePointer reports whether t, or a term of t when t is a type
// parameter, has the underlying type unsafe.Pointer.
func isUnsafePointer(t types.Type) bool {
	for _, u := range terms(t) {
		if b, ok := u.Underlying().(*types.Basic); ok && b.Kind() == types.UnsafePointer {
			return true
		}
	}
	return false
}

// checkNamed reports the type of ts when it is outside named and its method
// set has IdentName.
func checkNamed(pass *analysis.Pass, named map[pkgType]string, ts *ast.TypeSpec) {
	tn, ok := pass.TypesInfo.Defs[ts.Name].(*types.TypeName)
	if !ok || tn.IsAlias() || types.IsInterface(tn.Type()) {
		return
	}
	if _, ok := named[pkgType{pass.Pkg.Path(), tn.Name()}]; ok {
		return
	}
	if types.NewMethodSet(types.NewPointer(tn.Type())).Lookup(nil, "IdentName") != nil {
		pass.Reportf(ts.Name.Pos(), "%s: %s", tn.Name(), notNamed)
	}
}
