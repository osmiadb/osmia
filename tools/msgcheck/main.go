// Command msgcheck enforces four local rules so that secrets and user data
// values never reach errors or log lines:
//
//  1. Sink check: message templates passed to dberr.New, (*dberr.Error).Within,
//     dberr.ConstMsg, dberr.Const, dberr.Sprintf, dberr.Field, and
//     logging.Logger.Debug must be compile-time string constants (or
//     dberr.ConstMsg for Const, Sprintf, and Field, and fmt.Sprintf with a
//     constant format and safe arguments for New, Within, and Debug). Dynamic
//     arguments to dberr.Sprintf, dberr.Field*, events.*, and slog attributes
//     in logging.Logger.Debug must be constants, non-data numeric or boolean
//     values, dberr.Ident, dberr.Msg, or an audited structured non-secret type
//     (time.Duration, slog.Level, reasons.Error, connect.Code). The third
//     argument of events.ServerStarted may also be a zero-argument call to
//     (config.Config).Settings() on an untainted receiver, because Settings
//     omits Secret fields. It also rejects dberr.New with the reason of
//     another *dberr.Error.
//  2. Origin boundary: only the audited types in origin.go may implement
//     dberr.Named (including via embedded field promotion). Outside a type's
//     own package and internal/gen, composite literals, forging conversions,
//     and writes or addresses of its name field are forbidden. Callers of
//     types.ParseName, types.ParseOutputName, fencetoken.NewFenceID,
//     outboxkey.ParseTargetIdent, and (authz.Subject).ForAudit are restricted
//     to audited packages (and tests except for ForAudit).
//  3. Local error-cause and quoting-parser rules: intraprocedurally within
//     each function and across package-level var initializers, tainted data,
//     secrets, and opaque wrappers (types.Value, jsonvalue.Doc,
//     syntax.LiteralText, logentry.{StreamEvent,StreamHeader,EventText,
//     EventBytes}, streamkey.ReceiptToken, config.Secret,
//     fencetoken.{Digest,StaticDigest,BearerSecret},
//     authz.{TokenDigest,Subject},
//     net/http.Header, osmiav1 data types, tainted protobuf getters,
//     commitrequest.Schedule.Token, and logentry.TablePut.Value) may not flow
//     into fmt.Errorf, errors.New, errors.Join, dberr.Internal,
//     diskerr.{Corrupted,WriteFailed,Defect,Outside}, (*halt.Halter).Stop, or
//     halt.Record. Raw errors from quoting stdlib parsers
//     (strconv.{Atoi,Parse*,Unquote*}, time.Parse*, encoding/json*,
//     net/url.{Parse*,QueryUnescape,PathUnescape}, (*url.URL).Parse,
//     net/netip.Parse*, and UnmarshalText/UnmarshalJSON on time.Time and
//     netip.{Addr,AddrPort,Prefix}) may not be returned, wrapped, or passed
//     into a cause sink.
//  4. Local call-signature rule: any call whose receiver or argument is
//     tainted produces a tainted result unless listed in isSafeCall.
//
// //msgcheck:allow is forbidden everywhere except these four boundary files:
//   - internal/process/halt/halt.go
//   - internal/server/errors.go
//   - cmd/osmia/main.go
//   - test/harness/server.go
//
// It does not check test files.
//
//	go run ./tools/msgcheck ./...
//
// The exit code is 0 when it finds nothing, 3 when it reports a finding, and
// 1 when it cannot check the packages.
package main

import "golang.org/x/tools/go/analysis/singlechecker"

func main() { singlechecker.Main(Analyzer) }
