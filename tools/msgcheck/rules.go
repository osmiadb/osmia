package main

import (
	"go/types"
	"slices"
	"strings"
)

const (
	moduleInternal  = "github.com/osmiadb/osmia/internal/"
	dberrPkg        = moduleInternal + "dberr"
	diskerrPkg      = moduleInternal + "environment/diskerr"
	haltPkg         = moduleInternal + "process/halt"
	loggingPkg      = moduleInternal + "logging"
	eventsPkg       = moduleInternal + "gen/defs/events"
	configPkg       = moduleInternal + "process/config"
	fencetokenPkg   = moduleInternal + "fencetoken"
	outboxkeyPkg    = moduleInternal + "format/keyspace/outboxkey"
	typesPkg        = moduleInternal + "queryprocessor/types"
	authzPkg        = moduleInternal + "queryprocessor/authz"
	authManifestPkg = moduleInternal + "queryprocessor/authmanifest"
	catalogPkg      = moduleInternal + "queryprocessor/catalog"
	apiV1Pkg        = moduleInternal + "gen/osmia/v1"
	directive       = "//msgcheck:allow"
	notConstant     = "the message of an error or a log line is a constant, or a call of fmt.Sprintf with a constant format, because a message built from a value can hold data"
	notAllowed      = "an argument of an error or a log line is a constant, or has an integer, a float, or a boolean type, because another value can hold data"
	notData         = "an argument of an error or a log line is not the data of a value of a row, a literal, or a parameter, even when it is an integer, a float, or a boolean"
	notAttr         = "an attribute of a log line is a call of a function of log/slog with a constant key, so that msgcheck can check its value"
	notQuoteErr     = "a raw error from a quoting stdlib parser cannot be returned or passed into an error cause because it may quote user input"
	notAllowFile    = "//msgcheck:allow is forbidden outside boundary files (internal/process/halt/halt.go, internal/server/errors.go, cmd/osmia/main.go, test/harness/server.go)"
)

type pkgType struct{ pkg, name string }

var errorInterface = types.Universe.Lookup("error").Type().Underlying().(*types.Interface)

func isAllowFile(pkg, file string) bool {
	return (pkg == haltPkg && file == "halt.go") ||
		(pkg == moduleInternal+"server" && file == "errors.go") ||
		(pkg == "github.com/osmiadb/osmia/cmd/osmia" && file == "main.go") ||
		(pkg == "github.com/osmiadb/osmia/test/harness" && file == "server.go")
}

func isDataPkgType(p, n string) bool {
	switch p {
	case typesPkg:
		return n == "Value"
	case typesPkg + "/jsonvalue":
		return n == "Doc"
	case typesPkg + "/decimal":
		return n == "Decimal" || n == "Sum"
	case typesPkg + "/numeric":
		return n == "Number"
	case typesPkg + "/timeval":
		return n == "Timestamp" || n == "Date" || n == "Interval"
	case moduleInternal + "queryprocessor/sql/syntax":
		return n == "LiteralText"
	case moduleInternal + "format/keyspace":
		return n == "FenceCaller"
	case moduleInternal + "format/keyspace/streamkey":
		return n == "ReceiptToken"
	case moduleInternal + "format/logentry":
		return n == "StreamEvent" || n == "StreamHeader" || n == "EventText" || n == "EventBytes"
	case configPkg:
		return n == "Secret"
	case fencetokenPkg:
		return n == "Digest" || n == "StaticDigest" || n == "BearerSecret"
	case authzPkg:
		return n == "TokenDigest" || n == "Subject"
	case authManifestPkg:
		return n == "SecretText"
	case moduleInternal + "queryprocessor/auth/jose":
		return n == "UnverifiedJWT"
	case "net/http":
		return n == "Header"
	case apiV1Pkg:
		return strings.HasPrefix(n, "Value_") || slices.Contains([]string{
			"Value", "isValue_Kind", "Row", "ArrayValue", "StructValue", "MapValue", "MapEntry",
		}, n)
	}
	return false
}

func isTaintedMember(k pkgType, m string) bool {
	switch k.pkg {
	case moduleInternal + "commitrequest":
		return k.name == "Schedule" && m == "Token"
	case moduleInternal + "format/logentry":
		return k.name == "TablePut" && m == "Value"
	case apiV1Pkg:
		return slices.Contains([]string{
			"Sql", "GetSql", "Params", "GetParams",
			"PageToken", "GetPageToken", "FenceToken", "GetFenceToken",
			"IdempotencyKey", "GetIdempotencyKey", "IdempotencyFingerprint", "GetIdempotencyFingerprint",
			"Receipt", "GetReceipt", "Payload", "GetPayload", "Headers", "GetHeaders",
			"OrderingKey", "GetOrderingKey", "NextPageToken", "GetNextPageToken", "PrevPageToken", "GetPrevPageToken",
		}, m)
	}
	return false
}

func isSafeCall(fn *types.Func) bool {
	if fn.Pkg() == nil {
		return false
	}
	if r := fn.Signature().Recv(); r != nil {
		k, ok := namedKey(r.Type())
		if !ok {
			return false
		}
		switch k.pkg {
		case typesPkg:
			return k.name == "Value" && slices.Contains([]string{"IsNull", "Kind", "Len", "Entries"}, fn.Name()) ||
				k.name == "Type" && (fn.Name() == "Precision" || fn.Name() == "Scale")
		case typesPkg + "/decimal":
			return k.name == "Decimal" && (fn.Name() == "Scale" || fn.Name() == "IntegerDigits")
		case typesPkg + "/numeric":
			return k.name == "Number" && slices.Contains([]string{"Digits", "integerDigits", "scale"}, fn.Name())
		case moduleInternal + "queryprocessor/sql/syntax":
			return k.name == "LiteralText" && (fn.Name() == "Len" || fn.Name() == "IsEmpty")
		case moduleInternal + "format/keyspace":
			return k.name == "FenceCaller" && (fn.Name() == "TokenName" || fn.Name() == "IssuerName")
		case moduleInternal + "format/keyspace/eventkey":
			return (k.name == "EventTenantStats" || k.name == "EventShardStats") && fn.Name() == "Events"
		case moduleInternal + "format/keyspace/streamkey":
			return (k.name == "StreamTenantStats" || k.name == "StreamShardStats") && fn.Name() == "Events"
		case moduleInternal + "format/logentry":
			return (k.name == "EventText" || k.name == "EventBytes") && (fn.Name() == "Len" || fn.Name() == "IsEmpty") ||
				k.name == "StreamEvent" && fn.Name() == "Size" ||
				k.name == "Ticket" && fn.Name() == "LSN"
		case authzPkg:
			return k.name == "Subject" && fn.Name() == "ForAudit"
		case apiV1Pkg:
			return k.name == "StepResult" && (fn.Name() == "GetMatchedCount" || fn.Name() == "GetChangedCount")
		}
		return false
	}
	p, n := fn.Pkg().Path(), fn.Name()
	return p == "unicode/utf8" && slices.Contains([]string{"RuneCount", "RuneCountInString", "Valid", "ValidString"}, n) ||
		p == "errors" && n == "Is" ||
		p == typesPkg && n == "TypeOf" ||
		p == catalogPkg && n == "DecodeDescriptor" ||
		p == moduleInternal+"format/rowvalue" && (n == "CountedValueSize" || n == "CountedSize") ||
		p == dberrPkg && (n == "IdentOf" || n == "ProtoIdent")
}

func isSafeArgType(t types.Type) bool {
	for {
		switch u := types.Unalias(t).(type) {
		case *types.Pointer:
			t = u.Elem()
		case *types.Slice:
			t = u.Elem()
		default:
			k, ok := namedKey(t)
			return ok && (k.pkg == dberrPkg && (k.name == "Ident" || k.name == "Msg") ||
				k.pkg == "time" && k.name == "Duration" ||
				k.pkg == "log/slog" && k.name == "Level" ||
				k.pkg == moduleInternal+"gen/defs/reasons" && k.name == "Error" ||
				k.pkg == "connectrpc.com/connect/v2" && k.name == "Code")
		}
	}
}

func isCauseSink(fn *types.Func, argc int) bool {
	return argc == 1 && (isFunc(fn, dberrPkg, "Internal") ||
		isFunc(fn, diskerrPkg, "Corrupted") ||
		isFunc(fn, diskerrPkg, "WriteFailed") ||
		isFunc(fn, diskerrPkg, "Defect") ||
		isFunc(fn, diskerrPkg, "Outside") ||
		isFunc(fn, haltPkg, "Record")) ||
		argc == 2 && isMethod(fn, haltPkg, "Halter", "Stop")
}

func isQuotingParser(fn *types.Func) bool {
	if fn == nil || fn.Pkg() == nil {
		return false
	}
	p, n := fn.Pkg().Path(), fn.Name()
	if r := fn.Signature().Recv(); r != nil {
		if (p == "encoding/json" || p == "encoding/json/v2") && n == "Decode" {
			return true
		}
		k, ok := namedKey(r.Type())
		if !ok {
			return false
		}
		return k.pkg == "net/url" && k.name == "URL" && n == "Parse" ||
			(n == "UnmarshalText" || n == "UnmarshalJSON") && (k.pkg == "time" && k.name == "Time" ||
				k.pkg == "net/netip" && slices.Contains([]string{"Addr", "AddrPort", "Prefix"}, k.name))
	}
	return p == "strconv" && (n == "Atoi" || strings.HasPrefix(n, "Parse") || strings.HasPrefix(n, "Unquote")) ||
		(p == "time" || p == "net/url" || p == "net/netip") && strings.HasPrefix(n, "Parse") ||
		p == "net/url" && (n == "QueryUnescape" || n == "PathUnescape") ||
		(p == "encoding/json" || p == "encoding/json/v2") && strings.HasPrefix(n, "Unmarshal")
}

func isSafeFieldSelector(k pkgType, name string) bool {
	switch k.pkg {
	case typesPkg:
		return k.name == "Value" && (name == "kind" || name == "scale")
	case catalogPkg:
		return k.name == "Table" && name == "TTLInterval"
	case moduleInternal + "format/logentry":
		return k.name == "StreamEvent" && slices.Contains([]string{
			"EventID", "Seq", "EmittedAt", "VisibleAt",
			"HasTenant", "TenantTypeID", "HasOrderingKey", "HasName",
			"HasTick", "ScheduledAt", "Trigger",
		}, name)
	}
	return false
}

func checksQuotingAndFmt(pkg string) bool {
	return !strings.HasPrefix(pkg, "github.com/osmiadb/osmia/test/") &&
		!strings.HasPrefix(pkg, "github.com/osmiadb/osmia/tools/") &&
		!strings.HasPrefix(pkg, moduleInternal+"testkit/") &&
		pkg != moduleInternal+"opt" &&
		!strings.HasSuffix(pkg, "test")
}
