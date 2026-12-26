// Package main validates the SDK contract manifest, suites, companion files,
// and intra-scenario references under spec/sdk-contract/.
//
// Invariants:
//   - Manifest and suite files are decoded strictly with protojson
//     DiscardUnknown=false and must declare schema_version == 1.
//   - Registered suite_files and companion_files form an exact, sorted,
//     disjoint bijection with every regular file under the root directory
//     other than manifest.json.
//   - Scenario IDs and suite IDs are globally unique across all suites, and
//     every registered suite contains at least one scenario.
//   - Within each scenario, every slot, bidi stream, and handler gate
//     reference is defined before use with a compatible kind and state.
//   - Surrogate bidi stream scripts are non-empty, accept no step after
//     terminate, accept no client frame or duplicate half-close after
//     expect_client_half_close, and end with terminate.
//   - SDK handler gates move strictly from unseen to awaited to released.
//   - Within sdk_expectations, operation and operations are mutually exclusive.
//     Single operation forbids background and expect; every operation (single
//     or in operations) must be non-nil with non-empty trimmed kind; only
//     non-final operations entries may set background; and the last operations
//     entry cannot set expect when sdk_expectations.outcome is set.
//   - On surrogate scenarios that define operation or operations,
//     RPC_PROCEDURE_GET_SERVER_INFO must appear in surrogate.interactions when
//     client_options.required_feature_level > 0 or the first operation kind is
//     "Connect" or "GetServerInfo"; otherwise any
//     RPC_PROCEDURE_GET_SERVER_INFO interaction must have optional = true.
//   - SDK-expectation slots use a separate namespace from client_transcript
//     slots, require valid slot-name characters, cannot be redefined, and
//     every "$slot:<name>" input or expect.expected_watermark reference must
//     match a slot captured by a strictly earlier operation with the same
//     kind. sdk_expectations.outcome.expected_watermark may also reference a
//     watermark slot captured by the scenario's operation or operations.
//   - SDK-expectation duration, entropy, raw_param_inputs, and outcome
//     assertion fields enforce their presence flags (including
//     expected_result_count requiring check_result_count = true), lengths,
//     formats, conflicts, expected_error validity, and non-empty element
//     rules. Legacy non-zero/non-empty expected_rows, expected_callback_runs,
//     and expected_replayed remain accepted without check_*.
//   - capture_catalog_version_slot appears only on client_transcript actions
//     that receive DatabaseService response headers (unary_call,
//     server_stream_call, open_bidi, recv_bidi). In surrogate scenarios,
//     headers.matches_slot must reference a slot whose capture occurs at a
//     strictly earlier client_transcript position than the matched
//     interaction starts, whose surrogate interaction declares
//     x-osmia-catalog-version in response_headers, and with no intervening
//     matched interaction emitting a different x-osmia-catalog-version value
//     before the slot is first bound by matches_slot. An interaction that
//     client_transcript does not match is accepted only when match_mode is
//     STRICT_ORDER, the interaction is optional, and the capturing
//     interaction precedes it in script order (with no intervening matched
//     interaction emitting a different value before first bind).
//   - client_transcript assert_quiescent is allowed only in surrogate
//     scenarios because it inspects recorded surrogate exchanges.
//   - Every ErrorCoverageClaim targets a valid entry of
//     internal/gen/defs/reasons (or an unlisted fallback pair), cross-checks
//     the actual server_script, client_transcript, and sdk_expectations (never
//     allowing TransportDisconnectSpec to back fallback claims), and covers
//     100% of defs/reasons.txtpb rows, code_fallbacks, and
//     other_code_fallback across all required RPC-kind conditions.
//   - Every protobuf enum value in manifest and suite messages is defined,
//     and presence-bearing boolean oneof flags must be true when set.
//   - Every RpcProcedure matches its exchange, request payload, response
//     message, and bidi frame shape.
package main

import (
	"cmp"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	manifestFileName       = "manifest.json"
	requiredSchemaVersion  = 1
	slotInterpolationStart = "$slot:"
	builtinAdminTokenSlot  = slotName("admin_token")
	catalogVersionHeader   = "x-osmia-catalog-version"
)

var strictUnmarshal = protojson.UnmarshalOptions{DiscardUnknown: false}

type (
	relPath        string
	slotName       string
	streamID       string
	gateName       string
	scenarioID     string
	suiteID        string
	stepID         string
	interactionID  string
	eventPos       int
	interactionIdx int
)

type problem struct {
	file relPath
	msg  string
}

type slotKind uint8

const (
	slotString slotKind = iota + 1
	slotKey
	slotCatalogVersion
	slotRuleID
	slotToken
)

func (k slotKind) String() string {
	switch k {
	case slotString:
		return "string"
	case slotKey:
		return "idempotency_key"
	case slotCatalogVersion:
		return "catalog_version"
	case slotRuleID:
		return "rule_id"
	case slotToken:
		return "token"
	default:
		return fmt.Sprintf("slotKind(%d)", k)
	}
}

func (k slotKind) allowsStringInterpolation() bool {
	switch k {
	case slotString, slotKey, slotCatalogVersion, slotToken:
		return true
	case slotRuleID:
		return false
	default:
		return false
	}
}

func (k slotKind) allowsBearerToken() bool {
	switch k {
	case slotToken, slotString:
		return true
	case slotKey, slotCatalogVersion, slotRuleID:
		return false
	default:
		return false
	}
}

type streamState uint8

const (
	streamOpen streamState = iota + 1
	streamHalfClosed
	streamServerEnded
	streamClosed
)

type streamEntry struct {
	proc  contractv1.RpcProcedure
	state streamState
}

type surrogateBidiState uint8

const (
	surrogateBidiOpen surrogateBidiState = iota + 1
	surrogateBidiClientHalfClosed
	surrogateBidiTerminated
)

type gateState uint8

const (
	gateAwaited gateState = iota + 1
	gateReleased
)

type serverBackend interface {
	isServerBackend()
	allowsTestService() bool
	allowsClockControl() bool
	allowsAssertQuiescent() bool
}

type noBackend struct{}

func (noBackend) isServerBackend()            {}
func (noBackend) allowsTestService() bool     { return false }
func (noBackend) allowsClockControl() bool    { return false }
func (noBackend) allowsAssertQuiescent() bool { return false }

type surrogateBackend struct{}

func (surrogateBackend) isServerBackend()            {}
func (surrogateBackend) allowsTestService() bool     { return false }
func (surrogateBackend) allowsClockControl() bool    { return false }
func (surrogateBackend) allowsAssertQuiescent() bool { return true }

type realServerBackend struct {
	isolated bool
}

func (realServerBackend) isServerBackend()            {}
func (realServerBackend) allowsTestService() bool     { return true }
func (b realServerBackend) allowsClockControl() bool  { return b.isolated }
func (realServerBackend) allowsAssertQuiescent() bool { return false }

type procKind uint8

const (
	procInvalid procKind = iota
	procUnary
	procServerStream
	procBidiStream
)

func checkDir(root string) ([]problem, error) {
	problems, suites, canCheckCoverage, err := checkDirStructure(root)
	if err != nil {
		return nil, err
	}
	if canCheckCoverage {
		problems = append(problems, checkCoverage(suites)...)
	}
	sortProblems(problems)
	return problems, nil
}

func sortProblems(problems []problem) {
	slices.SortFunc(problems, func(a, b problem) int {
		if c := cmp.Compare(a.file, b.file); c != 0 {
			return c
		}
		return cmp.Compare(a.msg, b.msg)
	})
}

func checkDirStructure(root string) ([]problem, []loadedSuite, bool, error) {
	manifestPath := filepath.Join(root, manifestFileName)
	rawManifest, err := os.ReadFile(manifestPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return []problem{{file: manifestFileName, msg: "manifest file does not exist"}}, nil, false, nil
		}
		return nil, nil, false, err
	}
	var manifest contractv1.ContractManifest
	if err := strictUnmarshal.Unmarshal(rawManifest, &manifest); err != nil {
		return []problem{{file: manifestFileName, msg: fmt.Sprintf("invalid manifest JSON: %v", err)}}, nil, false, nil
	}

	var problems []problem
	add := func(file relPath, format string, args ...any) {
		problems = append(problems, problem{file: file, msg: fmt.Sprintf(format, args...)})
	}

	checkDefinedEnums("", manifest.ProtoReflect(), func(format string, args ...any) {
		add(manifestFileName, format, args...)
	})

	if manifest.GetSchemaVersion() != requiredSchemaVersion {
		add(manifestFileName, "schema_version = %d, want %d", manifest.GetSchemaVersion(), requiredSchemaVersion)
	}

	diskFiles, walkProblems, err := listDiskFiles(root)
	if err != nil {
		return nil, nil, false, err
	}
	problems = append(problems, walkProblems...)

	registered := make(map[relPath]string, len(manifest.GetSuiteFiles())+len(manifest.GetCompanionFiles()))
	suiteFiles := checkSortedPaths(manifest.GetSuiteFiles(), "suite_files", registered, add)

	companionPaths := make([]string, 0, len(manifest.GetCompanionFiles()))
	for _, cf := range manifest.GetCompanionFiles() {
		companionPaths = append(companionPaths, cf.GetPath())
	}
	checkSortedPaths(companionPaths, "companion_files", registered, add)

	// Check registered -> disk direction.
	for _, sf := range suiteFiles {
		if _, ok := diskFiles[sf]; !ok {
			add(manifestFileName, "suite_files entry %q does not exist on disk", sf)
		}
	}
	seenCompanions := make(map[relPath]bool, len(manifest.GetCompanionFiles()))
	for _, cf := range manifest.GetCompanionFiles() {
		rp := relPath(cf.GetPath())
		if !isValidRelPath(rp) || seenCompanions[rp] {
			continue
		}
		seenCompanions[rp] = true
		if _, ok := diskFiles[rp]; !ok {
			add(manifestFileName, "companion_files entry %q does not exist on disk", rp)
			continue
		}
		validateCompanionFile(root, rp, cf.GetKind(), add)
	}

	// Check disk -> registered direction (orphan files).
	for _, df := range slices.Sorted(maps.Keys(diskFiles)) {
		if df == manifestFileName {
			continue
		}
		if _, ok := registered[df]; !ok {
			add(df, "file is not registered in manifest.json suite_files or companion_files")
		}
	}

	seenSuites := map[suiteID]relPath{}
	seenScenarios := map[scenarioID]relPath{}
	var suites []loadedSuite
	allSuitesDecoded := true
	for _, sf := range suiteFiles {
		if _, ok := diskFiles[sf]; !ok {
			allSuitesDecoded = false
			continue
		}
		suite, suiteProblems, err := checkSuiteFile(root, sf, seenSuites, seenScenarios)
		if err != nil {
			return nil, nil, false, err
		}
		if suite == nil {
			allSuitesDecoded = false
		} else {
			suites = append(suites, loadedSuite{file: sf, suite: suite})
		}
		problems = append(problems, suiteProblems...)
	}

	sortProblems(problems)
	return problems, suites, allSuitesDecoded, nil
}

func listDiskFiles(root string) (map[relPath]bool, []problem, error) {
	files := map[relPath]bool{}
	var problems []problem
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == root {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rp := relPath(filepath.ToSlash(rel))
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			problems = append(problems, problem{file: rp, msg: "entry must be a regular file"})
			return nil
		}
		files[rp] = true
		return nil
	})
	return files, problems, err
}

func isValidRelPath(rp relPath) bool {
	s := string(rp)
	if s == "" || strings.Contains(s, "\\") || path.IsAbs(s) {
		return false
	}
	cleaned := path.Clean(s)
	return cleaned == s && cleaned != "." && cleaned != ".." && !strings.HasPrefix(cleaned, "../")
}

func checkSortedPaths(raw []string, field string, registered map[relPath]string, add func(relPath, string, ...any)) []relPath {
	out := make([]relPath, 0, len(raw))
	var prev relPath
	hasPrev := false
	for i, entry := range raw {
		rp := relPath(entry)
		if !isValidRelPath(rp) {
			add(manifestFileName, "%s[%d] %q must be a clean relative slash path", field, i, entry)
			continue
		}
		if rp == manifestFileName {
			add(manifestFileName, "%s[%d] must not reference %s", field, i, manifestFileName)
			continue
		}
		if hasPrev && rp <= prev {
			if rp == prev {
				add(manifestFileName, "%s contains duplicate path %q", field, rp)
			} else {
				add(manifestFileName, "%s is not sorted: %q appears after %q", field, rp, prev)
			}
		}
		prev = rp
		hasPrev = true
		if owner, dup := registered[rp]; dup {
			if owner != field {
				add(manifestFileName, "path %q appears in both %s and %s", rp, owner, field)
			}
			continue
		}
		registered[rp] = field
		out = append(out, rp)
	}
	return out
}

func validateCompanionFile(root string, rp relPath, kind contractv1.CompanionFileKind, add func(relPath, string, ...any)) {
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(string(rp))))
	if err != nil {
		add(rp, "cannot read companion file: %v", err)
		return
	}
	if len(data) == 0 {
		add(rp, "companion file is empty")
		return
	}
	if !utf8.Valid(data) {
		add(rp, "companion file must be valid UTF-8")
		return
	}
	switch kind {
	case contractv1.CompanionFileKind_COMPANION_FILE_KIND_UNSPECIFIED:
		add(rp, "companion file kind must not be COMPANION_FILE_KIND_UNSPECIFIED")
		return
	case contractv1.CompanionFileKind_COMPANION_FILE_KIND_SQL_SCHEMA:
		if path.Ext(string(rp)) != ".sql" {
			add(rp, "SQL schema companion file must have .sql extension")
		}
		return
	case contractv1.CompanionFileKind_COMPANION_FILE_KIND_QUERY_MANIFEST_TOML:
		if path.Ext(string(rp)) != ".toml" {
			add(rp, "query manifest companion file must have .toml extension")
		}
		return
	case contractv1.CompanionFileKind_COMPANION_FILE_KIND_CANONICAL_QUERY_IR_JSON:
		if path.Ext(string(rp)) != ".json" {
			add(rp, "canonical query IR companion file must have .json extension")
			return
		}
		var doc map[string]any
		if err := json.Unmarshal(data, &doc); err != nil {
			add(rp, "canonical query IR companion file is not a valid JSON object: %v", err)
		}
		return
	}
	add(rp, "unsupported companion file kind %d", kind)
}

func checkSuiteFile(root string, sf relPath, seenSuites map[suiteID]relPath, seenScenarios map[scenarioID]relPath) (*contractv1.ContractSuite, []problem, error) {
	raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(string(sf))))
	if err != nil {
		return nil, nil, err
	}
	var suite contractv1.ContractSuite
	if err := strictUnmarshal.Unmarshal(raw, &suite); err != nil {
		return nil, []problem{{file: sf, msg: fmt.Sprintf("invalid suite JSON: %v", err)}}, nil
	}

	var problems []problem
	add := func(format string, args ...any) {
		problems = append(problems, problem{file: sf, msg: fmt.Sprintf(format, args...)})
	}

	checkDefinedEnums("", suite.ProtoReflect(), add)

	if suite.GetSchemaVersion() != requiredSchemaVersion {
		add("schema_version = %d, want %d", suite.GetSchemaVersion(), requiredSchemaVersion)
	}
	sid := suiteID(suite.GetSuiteId())
	if sid == "" {
		add("suite_id must not be empty")
	} else if prev, dup := seenSuites[sid]; dup {
		add("duplicate suite_id %q (already declared in %s)", sid, prev)
	} else {
		seenSuites[sid] = sf
	}
	if strings.TrimSpace(suite.GetDescription()) == "" {
		add("description must not be empty")
	}
	if len(suite.GetScenarios()) == 0 {
		add("suite must contain at least one scenario")
	}

	for i, sc := range suite.GetScenarios() {
		scProblems := checkScenario(sf, i, sc, seenScenarios)
		problems = append(problems, scProblems...)
	}
	return &suite, problems, nil
}

func checkDefinedEnums(where string, msg protoreflect.Message, add func(string, ...any)) {
	msg.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		fw := string(fd.Name())
		if where != "" {
			fw = where + "." + fw
		}
		switch {
		case fd.IsList():
			list := v.List()
			for i := range list.Len() {
				checkValueDefinedEnum(fmt.Sprintf("%s[%d]", fw, i), fd, list.Get(i), add)
			}
		case fd.IsMap():
			mv := fd.MapValue()
			v.Map().Range(func(mk protoreflect.MapKey, val protoreflect.Value) bool {
				checkValueDefinedEnum(fmt.Sprintf("%s[%q]", fw, mk.String()), mv, val, add)
				return true
			})
		default:
			checkValueDefinedEnum(fw, fd, v, add)
		}
		return true
	})
}

func checkValueDefinedEnum(where string, fd protoreflect.FieldDescriptor, v protoreflect.Value, add func(string, ...any)) {
	switch fd.Kind() {
	case protoreflect.EnumKind:
		num := v.Enum()
		if fd.Enum().Values().ByNumber(num) == nil {
			add("%s: undefined enum value %d for %s", where, num, fd.Enum().FullName())
		}
	case protoreflect.MessageKind, protoreflect.GroupKind:
		if m := v.Message(); m.IsValid() {
			checkDefinedEnums(where, m, add)
		}
	case protoreflect.BoolKind,
		protoreflect.Int32Kind,
		protoreflect.Sint32Kind,
		protoreflect.Uint32Kind,
		protoreflect.Int64Kind,
		protoreflect.Sint64Kind,
		protoreflect.Uint64Kind,
		protoreflect.Sfixed32Kind,
		protoreflect.Fixed32Kind,
		protoreflect.FloatKind,
		protoreflect.Sfixed64Kind,
		protoreflect.Fixed64Kind,
		protoreflect.DoubleKind,
		protoreflect.StringKind,
		protoreflect.BytesKind:
	}
}
