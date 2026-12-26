package main

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiadefsv1 "github.com/osmiadb/osmia/internal/gen/osmia/defs/v1"
	contractv1 "github.com/osmiadb/osmia/internal/gen/osmia/sdkcontract/v1"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func writeFile(t *testing.T, root, rel, content string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", p, err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
}

func assertHasProblem(t *testing.T, problems []problem, substr string) {
	t.Helper()
	for _, p := range problems {
		if strings.Contains(p.msg, substr) || strings.Contains(string(p.file)+": "+p.msg, substr) {
			return
		}
	}
	t.Fatalf("problems = %+v, want substring %q", problems, substr)
}

func minimalManifest(suiteFiles, companionJSON string) string {
	if companionJSON == "" {
		companionJSON = "[]"
	}
	return `{
  "schema_version": 1,
  "suite_files": ` + suiteFiles + `,
  "companion_files": ` + companionJSON + `
}
`
}

func TestCheckDirValidMinimalAndCompanions(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeFile(t, dir, "manifest.json", minimalManifest(
		`["suites/a.json", "suites/empty.json"]`,
		`[
			{"path": "companions/queries.toml", "kind": "COMPANION_FILE_KIND_QUERY_MANIFEST_TOML"},
			{"path": "companions/query_ir.json", "kind": "COMPANION_FILE_KIND_CANONICAL_QUERY_IR_JSON"},
			{"path": "companions/schema.sql", "kind": "COMPANION_FILE_KIND_SQL_SCHEMA"}
		]`,
	))
	writeFile(t, dir, "suites/empty.json", `{
  "schema_version": 1,
  "suite_id": "empty",
  "description": "Empty stub suite.",
  "scenarios": []
}
`)
	writeFile(t, dir, "suites/a.json", `{
  "schema_version": 1,
  "suite_id": "suite_a",
  "description": "Minimal valid suite.",
  "scenarios": [
    {
      "id": "auth_and_slot_ok",
      "description": "Uses built-in admin_token when auth_enabled is true.",
      "server_script": {
        "real_in_memory": {
          "startup": { "auth_enabled": true },
          "isolated_process": true,
          "freeze_clock_at_start": true
        }
      },
      "client_transcript": [
        {
          "step_id": "s1",
          "bearer_token_slot": "$slot:admin_token",
          "capture_catalog_version_slot": "cv1",
          "unary_call": {
            "procedure": "RPC_PROCEDURE_EXECUTE_CATALOG_TX",
            "idempotency_key_slot": "k1",
            "request": {
              "execute_catalog_tx": {
                "statements": [{ "sql": "CREATE TABLE public.t (id INT64, PRIMARY KEY (id))" }]
              }
            },
            "expect": {
              "ok_message": { "execute_catalog_tx": {} }
            }
          }
        },
        {
          "step_id": "s2",
          "request_headers": { "x-osmia-min-catalog-version": "$slot:cv1" },
          "unary_call": {
            "procedure": "RPC_PROCEDURE_GET_SERVER_INFO",
            "request": { "get_server_info": {} },
            "expect": {
              "ok_message": { "get_server_info": {} }
            }
          }
        }
      ],
      "sdk_expectations": {
        "driver_steps": [
          { "await_handler_gate": "g1" },
          { "assert_handler_ctx_cancelled": "g1" },
          { "release_handler_gate": "g1" }
        ]
      }
    }
  ]
}
`)
	writeFile(t, dir, "companions/schema.sql", "CREATE TABLE public.t (id INT64, PRIMARY KEY (id));\n")
	writeFile(t, dir, "companions/queries.toml", "schema_version = 1\n")
	writeFile(t, dir, "companions/query_ir.json", `{"schema_version": 1}`+"\n")

	problems, _, _, err := checkDirStructure(dir)
	if err != nil {
		t.Fatalf("checkDir: %v", err)
	}
	if len(problems) != 0 {
		t.Fatalf("unexpected problems: %+v", problems)
	}
}

func TestCheckDirRejectsUnknownFields(t *testing.T) {
	t.Parallel()
	t.Run("manifest", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeFile(t, dir, "manifest.json", `{
  "schema_version": 1,
  "suite_files": [],
  "extra_unknown_field": true
}
`)
		problems, _, _, err := checkDirStructure(dir)
		if err != nil {
			t.Fatalf("checkDir: %v", err)
		}
		assertHasProblem(t, problems, "unknown field")
	})

	t.Run("suite", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeFile(t, dir, "manifest.json", minimalManifest(`["suites/s.json"]`, ""))
		writeFile(t, dir, "suites/s.json", `{
  "schema_version": 1,
  "suite_id": "s",
  "description": "d",
  "scenarios": [],
  "bogus": 123
}
`)
		problems, _, _, err := checkDirStructure(dir)
		if err != nil {
			t.Fatalf("checkDir: %v", err)
		}
		assertHasProblem(t, problems, "unknown field")
	})
}

func TestCheckDirRejectsSchemaVersionAndInventoryErrors(t *testing.T) {
	t.Parallel()
	t.Run("wrong schema version", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeFile(t, dir, "manifest.json", `{
  "schema_version": 2,
  "suite_files": ["suites/s.json"]
}
`)
		writeFile(t, dir, "suites/s.json", `{
  "schema_version": 0,
  "suite_id": "s",
  "description": "d",
  "scenarios": []
}
`)
		problems, _, _, err := checkDirStructure(dir)
		if err != nil {
			t.Fatalf("checkDir: %v", err)
		}
		assertHasProblem(t, problems, "schema_version = 2, want 1")
		assertHasProblem(t, problems, "schema_version = 0, want 1")
	})

	t.Run("orphan file", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeFile(t, dir, "manifest.json", minimalManifest(`[]`, ""))
		writeFile(t, dir, "suites/unregistered.json", `{}`)
		problems, _, _, err := checkDirStructure(dir)
		if err != nil {
			t.Fatalf("checkDir: %v", err)
		}
		assertHasProblem(t, problems, "not registered in manifest.json")
	})

	t.Run("missing registered files", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeFile(t, dir, "manifest.json", minimalManifest(
			`["suites/missing.json"]`,
			`[{"path": "companions/missing.sql", "kind": "COMPANION_FILE_KIND_SQL_SCHEMA"}]`,
		))
		problems, _, _, err := checkDirStructure(dir)
		if err != nil {
			t.Fatalf("checkDir: %v", err)
		}
		assertHasProblem(t, problems, `suite_files entry "suites/missing.json" does not exist`)
		assertHasProblem(t, problems, `companion_files entry "companions/missing.sql" does not exist`)
	})

	t.Run("unsorted and overlapping paths", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeFile(t, dir, "manifest.json", minimalManifest(
			`["suites/b.json", "suites/a.json", "../escape.json"]`,
			`[{"path": "suites/a.json", "kind": "COMPANION_FILE_KIND_SQL_SCHEMA"}]`,
		))
		writeFile(t, dir, "suites/a.json", `{"schema_version":1,"suite_id":"a","description":"d","scenarios":[]}`)
		writeFile(t, dir, "suites/b.json", `{"schema_version":1,"suite_id":"b","description":"d","scenarios":[]}`)
		problems, _, _, err := checkDirStructure(dir)
		if err != nil {
			t.Fatalf("checkDir: %v", err)
		}
		assertHasProblem(t, problems, "suite_files is not sorted")
		assertHasProblem(t, problems, "clean relative slash path")
		assertHasProblem(t, problems, "appears in both suite_files and companion_files")
	})

	t.Run("invalid companion files", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeFile(t, dir, "manifest.json", minimalManifest(
			`[]`,
			`[
				{"path": "c/bad.json", "kind": "COMPANION_FILE_KIND_CANONICAL_QUERY_IR_JSON"},
				{"path": "c/empty.sql", "kind": "COMPANION_FILE_KIND_SQL_SCHEMA"},
				{"path": "c/unspec.sql", "kind": "COMPANION_FILE_KIND_UNSPECIFIED"},
				{"path": "c/wrong.txt", "kind": "COMPANION_FILE_KIND_QUERY_MANIFEST_TOML"}
			]`,
		))
		writeFile(t, dir, "c/bad.json", "{not-json")
		writeFile(t, dir, "c/empty.sql", "")
		writeFile(t, dir, "c/unspec.sql", "CREATE TABLE public.t (id INT64, PRIMARY KEY (id));")
		writeFile(t, dir, "c/wrong.txt", "schema_version = 1")
		problems, _, _, err := checkDirStructure(dir)
		if err != nil {
			t.Fatalf("checkDir: %v", err)
		}
		assertHasProblem(t, problems, "not a valid JSON object")
		assertHasProblem(t, problems, "companion file is empty")
		assertHasProblem(t, problems, "COMPANION_FILE_KIND_UNSPECIFIED")
		assertHasProblem(t, problems, "must have .toml extension")
	})
}

func TestCheckDirRejectsDuplicateIDs(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeFile(t, dir, "manifest.json", minimalManifest(`["suites/a.json", "suites/b.json"]`, ""))
	suiteBody := `{
  "schema_version": 1,
  "suite_id": "dup_suite",
  "description": "d",
  "scenarios": [
    {
      "id": "dup_scenario",
      "description": "d",
      "server_script": { "real_in_memory": {} }
    }
  ]
}
`
	writeFile(t, dir, "suites/a.json", suiteBody)
	writeFile(t, dir, "suites/b.json", suiteBody)

	problems, _, _, err := checkDirStructure(dir)
	if err != nil {
		t.Fatalf("checkDir: %v", err)
	}
	assertHasProblem(t, problems, `duplicate suite_id "dup_suite"`)
	assertHasProblem(t, problems, `duplicate scenario id "dup_scenario"`)
}

func TestCheckDirRejectsBrokenReferences(t *testing.T) {
	t.Parallel()
	t.Run("surrogate slots", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeFile(t, dir, "manifest.json", minimalManifest(`["suites/s.json"]`, ""))
		writeFile(t, dir, "suites/s.json", `{
  "schema_version": 1,
  "suite_id": "s",
  "description": "d",
  "scenarios": [
    {
      "id": "bad_surrogate_slots",
      "description": "d",
      "server_script": {
        "surrogate": {
          "match_mode": "SURROGATE_MATCH_MODE_STRICT_ORDER",
          "interactions": [
            {
              "interaction_id": "i1",
              "procedure": "RPC_PROCEDURE_EXECUTE_TX",
              "headers": { "matches_slot": "missing_cv" },
              "unary": {
                "request": {
                  "idempotency_key": { "equals_slot": "k_before_capture" },
                  "execute_tx": { "steps": [{ "sql": "SELECT 1" }] }
                },
                "outcome": { "ok_unary": { "execute_tx": {} } }
              }
            }
          ]
        }
      }
    }
  ]
}
`)
		problems, _, _, err := checkDirStructure(dir)
		if err != nil {
			t.Fatalf("checkDir: %v", err)
		}
		assertHasProblem(t, problems, `headers.matches_slot "missing_cv" is not captured by any valid client_transcript`)
		assertHasProblem(t, problems, `equals_slot: slot "k_before_capture" is used before capture_auto_slot`)
	})

	t.Run("transcript slots streams and gates", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeFile(t, dir, "manifest.json", minimalManifest(`["suites/s.json"]`, ""))
		writeFile(t, dir, "suites/s.json", `{
  "schema_version": 1,
  "suite_id": "s",
  "description": "d",
  "scenarios": [
    {
      "id": "bad_refs",
      "description": "d",
      "server_script": { "real_in_memory": { "isolated_process": false } },
      "client_transcript": [
        {
          "step_id": "s1",
          "bearer_token_slot": "$slot:admin_token",
          "request_headers": { "x-osmia-min-catalog-version": "$slot:cv_late" },
          "unary_call": {
            "procedure": "RPC_PROCEDURE_EXECUTE_TX",
            "request": {
              "execute_tx": {
                "steps": [{
                  "sql": "ACK ON public.w $receipt",
                  "params": { "receipt": { "string_value": "$slot:r_missing" } }
                }]
              }
            },
            "expect": { "ok_message": { "execute_tx": {} } }
          }
        },
        {
          "step_id": "s2",
          "test_service_call": {
            "rule_id_slot": "rule_missing",
            "remove_boundary_rule": {}
          }
        },
        {
          "step_id": "s3",
          "test_service_call": {
            "assert_boundary_rule": { "rule_id_slot": "rule_missing" }
          }
        },
        {
          "step_id": "s4",
          "send_bidi": {
            "stream_id": "unopened",
            "consume": { "init": { "target": "public.w" } }
          }
        },
        {
          "step_id": "s5",
          "open_bidi": { "stream_id": "st1", "procedure": "RPC_PROCEDURE_CONSUME" }
        },
        {
          "step_id": "s6",
          "close_bidi": { "stream_id": "st1", "half_close_only": true }
        },
        {
          "step_id": "s7",
          "send_bidi": {
            "stream_id": "st1",
            "consume": { "credit": { "count": 1 } }
          }
        },
        {
          "step_id": "s8",
          "recv_bidi": {
            "stream_id": "st1",
            "expect": {
              "ok_message": { "consume": { "subscribed": { "target": "public.w" } } },
              "capture_receipt_slot": "bad_receipt"
            }
          }
        },
        {
          "step_id": "s9",
          "test_service_call": {
            "advance_clock": { "delta": "1s" }
          }
        },
        {
          "step_id": "s10",
          "capture_catalog_version_slot": "cv_late",
          "test_service_call": {
            "capture_rule_id_slot": "rid",
            "add_boundary_rule": {
              "spec": { "unlimited": true, "extend_block": { "delivery": "public.w" } }
            }
          }
        },
        {
          "step_id": "s11",
          "unary_call": {
            "procedure": "RPC_PROCEDURE_EXECUTE_TX",
            "request": {
              "execute_tx": {
                "steps": [{
                  "sql": "SELECT $p",
                  "params": { "p": { "string_value": "$slot:rid" } }
                }]
              }
            },
            "expect": { "ok_message": { "execute_tx": {} } }
          }
        }
      ],
      "sdk_expectations": {
        "driver_steps": [
          { "release_handler_gate": "g_missing" },
          { "assert_handler_ctx_cancelled": "g_missing" }
        ]
      }
    }
  ]
}
`)
		problems, _, _, err := checkDirStructure(dir)
		if err != nil {
			t.Fatalf("checkDir: %v", err)
		}
		assertHasProblem(t, problems, `bearer_token_slot: slot "admin_token" is used before it is defined`)
		assertHasProblem(t, problems, `request_headers["x-osmia-min-catalog-version"]: slot "cv_late" is used before it is defined`)
		assertHasProblem(t, problems, `slot "r_missing" is used before it is defined`)
		assertHasProblem(t, problems, `rule_id_slot: slot "rule_missing" is used before it is defined`)
		assertHasProblem(t, problems, `assert_boundary_rule.rule_id_slot: slot "rule_missing" is used before it is defined`)
		assertHasProblem(t, problems, `stream "unopened" is used before open_bidi`)
		assertHasProblem(t, problems, `cannot send on stream "st1" in state half-closed`)
		assertHasProblem(t, problems, `capture_receipt_slot requires an ok_message carrying consume.message`)
		assertHasProblem(t, problems, `advance_clock requires real_in_memory.isolated_process = true`)
		assertHasProblem(t, problems, `capture_catalog_version_slot is only valid on unary_call, server_stream_call, open_bidi, or recv_bidi`)
		assertHasProblem(t, problems, `slot "rid" has kind rule_id`)
		assertHasProblem(t, problems, `release_handler_gate: gate "g_missing" is used before await_handler_gate`)
		assertHasProblem(t, problems, `assert_handler_ctx_cancelled: gate "g_missing" is used before await_handler_gate`)
	})

	t.Run("invalid boundary rule and error spec", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeFile(t, dir, "manifest.json", minimalManifest(`["suites/s.json"]`, ""))
		writeFile(t, dir, "suites/s.json", `{
  "schema_version": 1,
  "suite_id": "s",
  "description": "d",
  "scenarios": [
    {
      "id": "bad_specs",
      "description": "d",
      "server_script": {
        "real_in_memory": {
          "isolated_process": false,
          "freeze_clock_at_start": true,
          "initial_boundary_rules": [
            { "times": 0, "tx_conflict": { "target": "TX_TARGET_UNSPECIFIED" } }
          ]
        }
      },
      "client_transcript": [
        {
          "step_id": "s1",
          "unary_call": {
            "procedure": "RPC_PROCEDURE_CONTROL",
            "request": { "control": { "sql": "PAUSE CONSUMER public.w" } },
            "expect": {
              "rpc_error": {
                "code": "UNAVAILABLE",
                "omit_error_info": true,
                "reason": "LEADER_UNAVAILABLE"
              }
            }
          }
        }
      ]
    }
  ]
}
`)
		problems, _, _, err := checkDirStructure(dir)
		if err != nil {
			t.Fatalf("checkDir: %v", err)
		}
		assertHasProblem(t, problems, "freeze_clock_at_start requires isolated_process = true")
		assertHasProblem(t, problems, "times must be > 0")
		assertHasProblem(t, problems, "tx_conflict.target must not be TX_TARGET_UNSPECIFIED")
		assertHasProblem(t, problems, "omit_error_info = true")
	})
}

func TestCheckDirRejectsNonRegularFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeFile(t, dir, "manifest.json", minimalManifest(`[]`, ""))
	target := filepath.Join(t.TempDir(), "outside.json")
	if err := os.WriteFile(target, []byte("{}"), 0o644); err != nil {
		t.Fatalf("write target: %v", err)
	}
	linkPath := filepath.Join(dir, "suites", "link.json")
	if err := os.MkdirAll(filepath.Dir(linkPath), 0o755); err != nil {
		t.Fatalf("mkdir suites: %v", err)
	}
	if err := os.Symlink(target, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	problems, _, _, err := checkDirStructure(dir)
	if err != nil {
		t.Fatalf("checkDir: %v", err)
	}
	assertHasProblem(t, problems, "entry must be a regular file")
}

func TestCheckDirScenarioValidationTable(t *testing.T) {
	t.Parallel()
	wrapSuite := func(scenarios string) string {
		return `{"schema_version":1,"suite_id":"s","description":"d","scenarios":[` + scenarios + `]}`
	}
	realAuth := `{"real_in_memory":{"startup":{"auth_enabled":true},"isolated_process":true}}`
	realNoAuth := `{"real_in_memory":{"isolated_process":true}}`
	realShared := `{"real_in_memory":{"isolated_process":false}}`
	surStrict := func(interactions string) string {
		return `{"surrogate":{"match_mode":"SURROGATE_MATCH_MODE_STRICT_ORDER","interactions":[` + interactions + `]}}`
	}
	surFIFO := func(interactions string) string {
		return `{"surrogate":{"match_mode":"SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO","interactions":[` + interactions + `]}}`
	}
	infoCall := `{"step_id":"a","unary_call":{"procedure":"RPC_PROCEDURE_GET_SERVER_INFO","request":{"get_server_info":{}},"expect":{"ok_message":{"get_server_info":{}}}}}`
	infoInteraction := `{"interaction_id":"i0","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`
	ddlInteraction := func(id, hdrs string) string {
		return `{"interaction_id":"` + id + `","procedure":"RPC_PROCEDURE_EXECUTE_CATALOG_TX","unary":{"request":{"execute_catalog_tx":{}}` + hdrs + `,"outcome":{"ok_unary":{"execute_catalog_tx":{}}}}}`
	}
	ddlCall := func(step, capSlot string) string {
		capField := ""
		if capSlot != "" {
			capField = `,"capture_catalog_version_slot":"` + capSlot + `"`
		}
		return `{"step_id":"` + step + `"` + capField + `,"unary_call":{"procedure":"RPC_PROCEDURE_EXECUTE_CATALOG_TX","request":{"execute_catalog_tx":{}},"expect":{"ok_message":{"execute_catalog_tx":{}}}}}`
	}
	bidiConsume := func(steps string) string {
		return surStrict(`{"interaction_id":"b1","procedure":"RPC_PROCEDURE_CONSUME","bidi_stream":{"steps":[` + steps + `]}}`)
	}
	consumeInit := `{"expect_client":{"consume":{"init":{"target":"public.w"}}}}`
	termEOF := `{"terminate":{"stream_eof":true}}`

	cases := []struct {
		name     string
		manifest string
		suite    string
		want     string
	}{
		// Watermark capture on server streams (QUERY / WATCH).
		{
			name: "query_watermark_stream_eof_valid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"q1","server_stream_call":{"procedure":"RPC_PROCEDURE_QUERY","request":{"query":{"sql":"SELECT 1"}},"expect_frames":[{"query":{}}],"expect_terminal":{"stream_eof":true,"capture_watermark_slot":"wm"}}},
				{"step_id":"q2","server_stream_call":{"procedure":"RPC_PROCEDURE_QUERY","request":{"query":{"sql":"SELECT 1","min_watermark":"$slot:wm"}},"expect_frames":[{"query":{}}],"expect_terminal":{"stream_eof":true}}}
			]}`),
		},
		{
			name: "watch_watermark_stream_eof_valid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"w1","server_stream_call":{"procedure":"RPC_PROCEDURE_WATCH","request":{"watch":{"sql":"SELECT 1"}},"expect_frames":[{"watch":{"state":"WATCH_STATE_CHANGED"}}],"expect_terminal":{"stream_eof":true,"capture_watermark_slot":"wm"}}},
				{"step_id":"w2","server_stream_call":{"procedure":"RPC_PROCEDURE_WATCH","request":{"watch":{"sql":"SELECT 1","after_watermark":"$slot:wm"}},"expect_frames":[{"watch":{"state":"WATCH_STATE_WATCHING"}}],"expect_terminal":{"stream_eof":true}}}
			]}`),
		},
		{
			name: "watch_watermark_transport_error_valid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"w1","server_stream_call":{"procedure":"RPC_PROCEDURE_WATCH","request":{"watch":{"sql":"SELECT 1"}},"expect_frames":[{"watch":{"state":"WATCH_STATE_CHANGED"}}],"expect_terminal":{"transport_error":true,"capture_watermark_slot":"wm"}}}
			]}`),
		},
		{
			name: "query_watermark_without_frames_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"q1","server_stream_call":{"procedure":"RPC_PROCEDURE_QUERY","request":{"query":{"sql":"SELECT 1"}},"expect_frames":[],"expect_terminal":{"stream_eof":true,"capture_watermark_slot":"wm"}}}
			]}`),
			want: "capture_watermark_slot on QUERY requires at least one expect_frames entry carrying query",
		},
		{
			name: "watch_watermark_heartbeat_only_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"w1","server_stream_call":{"procedure":"RPC_PROCEDURE_WATCH","request":{"watch":{"sql":"SELECT 1"}},"expect_frames":[{"watch":{"state":"WATCH_STATE_HEARTBEAT"}}],"expect_terminal":{"stream_eof":true,"capture_watermark_slot":"wm"}}}
			]}`),
			want: "capture_watermark_slot on WATCH requires at least one non-heartbeat expect_frames entry carrying watch",
		},
		{
			name: "unary_control_watermark_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"c1","unary_call":{"procedure":"RPC_PROCEDURE_CONTROL","request":{"control":{"sql":"PAUSE CONSUMER public.w"}},"expect":{"ok_message":{"control":{}},"capture_watermark_slot":"wm"}}}
			]}`),
			want: "capture_watermark_slot is not valid for procedure RPC_PROCEDURE_CONTROL",
		},

		// Literal vs $slot:<name> bearer_token_slot.
		{
			name: "bearer_token_literal_valid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"a","bearer_token_slot":"osmia_tok_literal","unary_call":{"procedure":"RPC_PROCEDURE_GET_SERVER_INFO","request":{"get_server_info":{}},"expect":{"ok_message":{"get_server_info":{}}}}}
			]}`),
		},
		{
			name: "bearer_token_slot_valid_with_auth",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realAuth + `,"client_transcript":[
				{"step_id":"a","bearer_token_slot":"$slot:admin_token","unary_call":{"procedure":"RPC_PROCEDURE_GET_SERVER_INFO","request":{"get_server_info":{}},"expect":{"ok_message":{"get_server_info":{}}}}}
			]}`),
		},
		{
			name: "bearer_token_slot_empty_name_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realAuth + `,"client_transcript":[
				{"step_id":"a","bearer_token_slot":"$slot:","unary_call":{"procedure":"RPC_PROCEDURE_GET_SERVER_INFO","request":{"get_server_info":{}},"expect":{"ok_message":{"get_server_info":{}}}}}
			]}`),
			want: "bearer_token_slot: empty slot reference",
		},
		{
			name: "bearer_token_slot_undefined_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"a","bearer_token_slot":"$slot:missing_tok","unary_call":{"procedure":"RPC_PROCEDURE_GET_SERVER_INFO","request":{"get_server_info":{}},"expect":{"ok_message":{"get_server_info":{}}}}}
			]}`),
			want: `bearer_token_slot: slot "missing_tok" is used before it is defined`,
		},
		{
			name: "bearer_token_slot_wrong_kind_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"a","unary_call":{"procedure":"RPC_PROCEDURE_EXECUTE_TX","idempotency_key_slot":"k1","request":{"execute_tx":{}},"expect":{"ok_message":{"execute_tx":{}}}}},
				{"step_id":"b","bearer_token_slot":"$slot:k1","unary_call":{"procedure":"RPC_PROCEDURE_GET_SERVER_INFO","request":{"get_server_info":{}},"expect":{"ok_message":{"get_server_info":{}}}}}
			]}`),
			want: `bearer_token_slot: slot "k1" has kind idempotency_key, want token or string`,
		},

		// Undefined protobuf enum numbers globally.
		{
			name:     "manifest_undefined_companion_kind",
			manifest: minimalManifest(`["suites/s.json"]`, `[{"path":"c.sql","kind":99}]`),
			suite:    wrapSuite(``),
			want:     "undefined enum value 99 for osmia.sdkcontract.v1.CompanionFileKind",
		},
		{
			name:  "undefined_match_mode",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":{"surrogate":{"match_mode":99,"interactions":[` + infoInteraction + `]}}}`),
			want:  "undefined enum value 99 for osmia.sdkcontract.v1.SurrogateMatchMode",
		},
		{
			name:  "undefined_disconnect_mode",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","unary":{"outcome":{"disconnect":{"mode":77}}}}`) + `}`),
			want:  "undefined enum value 77 for osmia.sdkcontract.v1.DisconnectMode",
		},
		{
			name:  "undefined_boundary_target_and_stage",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":{"real_in_memory":{"initial_boundary_rules":[{"times":1,"commit_unknown":{"target":9,"stage":9}}]}}}`),
			want:  "undefined enum value 9 for osmia.v1.TxTarget",
		},
		{
			name:  "undefined_boundary_stage",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":{"real_in_memory":{"initial_boundary_rules":[{"times":1,"commit_unknown":{"target":"TX_TARGET_INTERACTIVE","stage":9}}]}}}`),
			want:  "undefined enum value 9 for osmia.v1.CommitBoundaryStage",
		},
		{
			name:  "undefined_retry_condition",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"error_claims":[{"reason":"TX_CONFLICT","condition":99,"expected_retry":true}]}`),
			want:  "undefined enum value 99 for osmia.sdkcontract.v1.RetryCondition",
		},
		{
			name:  "undefined_rpc_code",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_CONTROL","unary":{"outcome":{"rpc_error":{"code":99}}}}`) + `}`),
			want:  "undefined enum value 99 for google.rpc.Code",
		},
		{
			name:  "undefined_forbidden_procedure",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(infoInteraction) + `,"client_transcript":[{"step_id":"q","assert_quiescent":{"forbidden_procedures":[99]}}]}`),
			want:  "undefined enum value 99 for osmia.sdkcontract.v1.RpcProcedure",
		},

		// Meaningless false boolean oneof flags.
		{
			name:  "surrogate_terminate_stream_eof_false",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + bidiConsume(consumeInit+`,{"terminate":{"stream_eof":false}}`) + `}`),
			want:  "terminate.stream_eof must be true when set",
		},
		{
			name:  "surrogate_expect_client_half_close_false",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + bidiConsume(consumeInit+`,{"expect_client_half_close":false},`+termEOF) + `}`),
			want:  "expect_client_half_close must be true when set",
		},
		{
			name:  "surrogate_must_be_empty_false",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","unary":{"request":{"idempotency_key":{"must_be_empty":false},"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`) + `}`),
			want:  "idempotency_key.must_be_empty must be true when set",
		},
		{
			name: "transcript_must_be_empty_false",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"a","unary_call":{"procedure":"RPC_PROCEDURE_GET_SERVER_INFO","request":{"idempotency_key":{"must_be_empty":false},"get_server_info":{}},"expect":{"ok_message":{"get_server_info":{}}}}}
			]}`),
			want: "idempotency_key.must_be_empty must be true when set",
		},
		{
			name:  "header_require_absent_false",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"require_absent":false},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`) + `}`),
			want:  "headers.require_absent must be true when set",
		},

		// Surrogate bidi stream state machine.
		{
			name:  "surrogate_bidi_empty_steps",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + bidiConsume(``) + `}`),
			want:  "bidi_stream.steps must not be empty",
		},
		{
			name:  "surrogate_bidi_missing_terminate",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + bidiConsume(consumeInit) + `}`),
			want:  "bidi_stream.steps must end with terminate",
		},
		{
			name:  "surrogate_bidi_step_after_terminate",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + bidiConsume(consumeInit+`,`+termEOF+`,`+termEOF) + `}`),
			want:  "step is not allowed after terminate",
		},
		{
			name:  "surrogate_bidi_client_after_half_close",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + bidiConsume(`{"expect_client_half_close":true},`+consumeInit+`,`+termEOF) + `}`),
			want:  "expect_client is not allowed after expect_client_half_close",
		},
		{
			name:  "surrogate_bidi_duplicate_half_close",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + bidiConsume(`{"expect_client_half_close":true},{"expect_client_half_close":true},`+termEOF) + `}`),
			want:  "duplicate expect_client_half_close",
		},

		// SDK handler gate state machine.
		{
			name:  "gate_duplicate_await",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"sdk_expectations":{"driver_steps":[{"await_handler_gate":"g"},{"await_handler_gate":"g"}]}}`),
			want:  `duplicate gate "g"`,
		},
		{
			name:  "gate_duplicate_release",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"sdk_expectations":{"driver_steps":[{"await_handler_gate":"g"},{"release_handler_gate":"g"},{"release_handler_gate":"g"}]}}`),
			want:  `release_handler_gate: gate "g" is already released`,
		},
		{
			name:  "gate_assert_cancelled_after_release",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"sdk_expectations":{"driver_steps":[{"await_handler_gate":"g"},{"release_handler_gate":"g"},{"assert_handler_ctx_cancelled":"g"}]}}`),
			want:  `assert_handler_ctx_cancelled: gate "g" is already released`,
		},

		// capture_catalog_version_slot sources and causal ordering for matches_slot.
		{
			name: "catalog_slot_on_send_bidi_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"o","open_bidi":{"stream_id":"s1","procedure":"RPC_PROCEDURE_CONSUME"}},
				{"step_id":"s","capture_catalog_version_slot":"cv","send_bidi":{"stream_id":"s1","consume":{"init":{"target":"public.w"}}}}
			]}`),
			want: "capture_catalog_version_slot is only valid on unary_call, server_stream_call, open_bidi, or recv_bidi",
		},
		{
			name: "catalog_slot_on_close_bidi_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"o","open_bidi":{"stream_id":"s1","procedure":"RPC_PROCEDURE_CONSUME"}},
				{"step_id":"c","capture_catalog_version_slot":"cv","close_bidi":{"stream_id":"s1"}}
			]}`),
			want: "capture_catalog_version_slot is only valid on unary_call, server_stream_call, open_bidi, or recv_bidi",
		},
		{
			name: "catalog_slot_on_assert_quiescent_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(infoInteraction) + `,"client_transcript":[
				{"step_id":"q","capture_catalog_version_slot":"cv","assert_quiescent":{}}
			]}`),
			want: "capture_catalog_version_slot is only valid on unary_call, server_stream_call, open_bidi, or recv_bidi",
		},
		{
			name: "matches_slot_overwritten_before_first_bind_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				ddlInteraction("i0", `,"response_headers":{"x-osmia-catalog-version":"8"}`)+
					`,`+ddlInteraction("i1", `,"response_headers":{"x-osmia-catalog-version":"7"}`)+
					`,{"interaction_id":"i2","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"newer"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "newer") + `,` + ddlCall("s1", "older") + `,` + infoCall + `]}`),
			want: `headers.matches_slot "newer" expects x-osmia-catalog-version "8" from interaction "i0", but latest emitted value before first bind is "7"`,
		},
		{
			name: "matches_slot_bound_before_later_version_valid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				ddlInteraction("i0", `,"response_headers":{"x-osmia-catalog-version":"8"}`)+
					`,{"interaction_id":"i1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"newer"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`+
					`,`+ddlInteraction("i2", `,"response_headers":{"x-osmia-catalog-version":"7"}`)+
					`,{"interaction_id":"i3","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"newer"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "newer") + `,` + infoCall + `,` + ddlCall("s2", "older") + `,{"step_id":"b","unary_call":{"procedure":"RPC_PROCEDURE_GET_SERVER_INFO","request":{"get_server_info":{}},"expect":{"ok_message":{"get_server_info":{}}}}}]}`),
		},
		{
			name: "matches_slot_unplayed_optional_after_different_version_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				ddlInteraction("i0", `,"response_headers":{"x-osmia-catalog-version":"8"}`)+
					`,`+ddlInteraction("i1", `,"response_headers":{"x-osmia-catalog-version":"7"}`)+
					`,{"interaction_id":"i2","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","optional":true,"headers":{"matches_slot":"newer"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "newer") + `,` + ddlCall("s1", "older") + `]}`),
			want: `headers.matches_slot "newer" expects x-osmia-catalog-version "8" from interaction "i0", but latest emitted value before first bind is "7"`,
		},
		{
			name: "matches_slot_unplayed_optional_before_later_bind_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				ddlInteraction("i0", `,"response_headers":{"x-osmia-catalog-version":"8"}`)+
					`,`+ddlInteraction("i1", `,"response_headers":{"x-osmia-catalog-version":"7"}`)+
					`,{"interaction_id":"i2","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","optional":true,"headers":{"matches_slot":"newer"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`+
					`,`+ddlInteraction("i3", `,"response_headers":{"x-osmia-catalog-version":"8"}`)+
					`,{"interaction_id":"i4","procedure":"RPC_PROCEDURE_CONTROL","headers":{"matches_slot":"newer"},"unary":{"request":{"control":{"sql":"PAUSE CONSUMER public.w"}},"outcome":{"ok_unary":{"control":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "newer") + `,` + ddlCall("s1", "") + `,` + ddlCall("s3", "") + `,{"step_id":"s4","unary_call":{"procedure":"RPC_PROCEDURE_CONTROL","request":{"control":{"sql":"PAUSE CONSUMER public.w"}},"expect":{"ok_message":{"control":{}}}}}]}`),
			want: `headers.matches_slot "newer" expects x-osmia-catalog-version "8" from interaction "i0", but latest emitted value before first bind is "7"`,
		},
		{
			name: "matches_slot_unplayed_optional_after_prior_bind_valid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				ddlInteraction("i0", `,"response_headers":{"x-osmia-catalog-version":"8"}`)+
					`,{"interaction_id":"i1","procedure":"RPC_PROCEDURE_CONTROL","headers":{"matches_slot":"newer"},"unary":{"request":{"control":{"sql":"PAUSE CONSUMER public.w"}},"outcome":{"ok_unary":{"control":{}}}}}`+
					`,`+ddlInteraction("i2", `,"response_headers":{"x-osmia-catalog-version":"7"}`)+
					`,{"interaction_id":"i3","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","optional":true,"headers":{"matches_slot":"newer"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "newer") + `,{"step_id":"s1","unary_call":{"procedure":"RPC_PROCEDURE_CONTROL","request":{"control":{"sql":"PAUSE CONSUMER public.w"}},"expect":{"ok_message":{"control":{}}}}},` + ddlCall("s2", "") + `]}`),
		},
		{
			name: "matches_slot_prior_interaction_strict_valid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				ddlInteraction("i0", `,"response_headers":{"x-osmia-catalog-version":"7"}`)+
					`,{"interaction_id":"i1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "cv") + `,` + infoCall + `]}`),
		},
		{
			name: "matches_slot_prior_bidi_recv_valid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				`{"interaction_id":"b0","procedure":"RPC_PROCEDURE_TRANSACTION","bidi_stream":{"response_headers":{"x-osmia-catalog-version":"7"},"steps":[{"expect_client":{"transaction":{"begin":{}}}},{"send_server":{"transaction":{"begun":{}}}},`+termEOF+`]}}`+
					`,{"interaction_id":"i1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[
				{"step_id":"o","open_bidi":{"stream_id":"t1","procedure":"RPC_PROCEDURE_TRANSACTION"}},
				{"step_id":"b","send_bidi":{"stream_id":"t1","transaction":{"begin":{}}}},
				{"step_id":"r","capture_catalog_version_slot":"cv","recv_bidi":{"stream_id":"t1","expect":{"ok_message":{"transaction":{"begun":{}}}}}},
				` + infoCall + `
			]}`),
		},
		{
			name: "matches_slot_prior_interaction_fifo_valid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surFIFO(
				`{"interaction_id":"i1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`+
					`,`+ddlInteraction("i0", `,"response_headers":{"x-osmia-catalog-version":"7"}`),
			) + `,"client_transcript":[` + ddlCall("s0", "cv") + `,` + infoCall + `]}`),
		},
		{
			name: "matches_slot_same_interaction_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_EXECUTE_CATALOG_TX","headers":{"matches_slot":"cv"},"unary":{"request":{"execute_catalog_tx":{}},"response_headers":{"x-osmia-catalog-version":"7"},"outcome":{"ok_unary":{"execute_catalog_tx":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "cv") + `]}`),
			want: `headers.matches_slot "cv" must be captured at a client_transcript step strictly before this interaction starts`,
		},
		{
			name: "matches_slot_future_interaction_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`+
					`,`+ddlInteraction("i1", `,"response_headers":{"x-osmia-catalog-version":"7"}`),
			) + `,"client_transcript":[` + infoCall + `,` + ddlCall("s1", "cv") + `]}`),
			want: `headers.matches_slot "cv" must be captured at a client_transcript step strictly before this interaction starts`,
		},
		{
			name: "matches_slot_bidi_recv_after_unary_strict_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				`{"interaction_id":"b0","procedure":"RPC_PROCEDURE_TRANSACTION","bidi_stream":{"response_headers":{"x-osmia-catalog-version":"7"},"steps":[{"expect_client":{"transaction":{"begin":{}}}},{"send_server":{"transaction":{"begun":{}}}},`+termEOF+`]}}`+
					`,{"interaction_id":"i1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[
				{"step_id":"o","open_bidi":{"stream_id":"t1","procedure":"RPC_PROCEDURE_TRANSACTION"}},
				{"step_id":"b","send_bidi":{"stream_id":"t1","transaction":{"begin":{}}}},
				` + infoCall + `,
				{"step_id":"r","capture_catalog_version_slot":"cv","recv_bidi":{"stream_id":"t1","expect":{"ok_message":{"transaction":{"begun":{}}}}}}
			]}`),
			want: `headers.matches_slot "cv" must be captured at a client_transcript step strictly before this interaction starts`,
		},
		{
			name: "matches_slot_bidi_recv_after_unary_fifo_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surFIFO(
				`{"interaction_id":"b0","procedure":"RPC_PROCEDURE_TRANSACTION","bidi_stream":{"response_headers":{"x-osmia-catalog-version":"7"},"steps":[{"expect_client":{"transaction":{"begin":{}}}},{"send_server":{"transaction":{"begun":{}}}},`+termEOF+`]}}`+
					`,{"interaction_id":"i1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[
				{"step_id":"o","open_bidi":{"stream_id":"t1","procedure":"RPC_PROCEDURE_TRANSACTION"}},
				{"step_id":"b","send_bidi":{"stream_id":"t1","transaction":{"begin":{}}}},
				` + infoCall + `,
				{"step_id":"r","capture_catalog_version_slot":"cv","recv_bidi":{"stream_id":"t1","expect":{"ok_message":{"transaction":{"begun":{}}}}}}
			]}`),
			want: `headers.matches_slot "cv" must be captured at a client_transcript step strictly before this interaction starts`,
		},
		{
			name:  "matches_slot_empty_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":""},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`) + `}`),
			want:  "headers.matches_slot must not be empty",
		},
		{
			name: "matches_slot_unplayed_optional_strict_prior_valid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				ddlInteraction("i0", `,"response_headers":{"x-osmia-catalog-version":"7"}`)+
					`,{"interaction_id":"i1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","optional":true,"headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "cv") + `]}`),
		},
		{
			name: "matches_slot_unplayed_required_strict_prior_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				ddlInteraction("i0", `,"response_headers":{"x-osmia-catalog-version":"7"}`)+
					`,{"interaction_id":"i1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "cv") + `]}`),
			want: `headers.matches_slot "cv" cannot verify prior capture because interaction is not matched by client_transcript`,
		},
		{
			name: "matches_slot_unplayed_optional_strict_future_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","optional":true,"headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`+
					`,`+ddlInteraction("i1", `,"response_headers":{"x-osmia-catalog-version":"7"}`),
			) + `,"client_transcript":[` + ddlCall("s0", "cv") + `]}`),
			want: `headers.matches_slot "cv" cannot verify prior capture because interaction is not matched by client_transcript`,
		},
		{
			name: "matches_slot_unplayed_optional_fifo_prior_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surFIFO(
				ddlInteraction("i0", `,"response_headers":{"x-osmia-catalog-version":"7"}`)+
					`,{"interaction_id":"i1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","optional":true,"headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "cv") + `]}`),
			want: `headers.matches_slot "cv" cannot verify prior capture because interaction is not matched by client_transcript`,
		},
		{
			name: "matches_slot_strict_blocked_by_required_interaction",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				`{"interaction_id":"blocker","procedure":"RPC_PROCEDURE_CONTROL","unary":{"request":{"control":{"sql":"PAUSE CONSUMER public.w"}},"outcome":{"ok_unary":{"control":{}}}}}`+
					`,`+ddlInteraction("i1", `,"response_headers":{"x-osmia-catalog-version":"7"}`)+
					`,{"interaction_id":"i2","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "cv") + `,` + infoCall + `]}`),
			want: "does not emit x-osmia-catalog-version response header",
		},
		{
			name:  "gate_empty_release",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"sdk_expectations":{"driver_steps":[{"release_handler_gate":""}]}}`),
			want:  "release_handler_gate must not be empty",
		},
		{
			name:  "gate_empty_assert_cancelled",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"sdk_expectations":{"driver_steps":[{"assert_handler_ctx_cancelled":""}]}}`),
			want:  "assert_handler_ctx_cancelled must not be empty",
		},
		{
			name: "execute_tx_watermark_non_ok_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"tx","unary_call":{"procedure":"RPC_PROCEDURE_EXECUTE_TX","request":{"execute_tx":{"steps":[{"sql":"SELECT 1"}]}},"expect":{"rpc_error":{"code":"UNAVAILABLE"},"capture_watermark_slot":"wm"}}}
			]}`),
			want: "capture_watermark_slot requires ok_message",
		},
		{
			name: "transaction_watermark_without_committed_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"o","open_bidi":{"stream_id":"t1","procedure":"RPC_PROCEDURE_TRANSACTION"}},
				{"step_id":"r","recv_bidi":{"stream_id":"t1","expect":{"ok_message":{"transaction":{"begun":{}}},"capture_watermark_slot":"wm"}}}
			]}`),
			want: "capture_watermark_slot on TRANSACTION requires ok_message carrying transaction.committed",
		},
		{
			name: "transaction_watermark_non_ok_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"o","open_bidi":{"stream_id":"t1","procedure":"RPC_PROCEDURE_TRANSACTION"}},
				{"step_id":"r","recv_bidi":{"stream_id":"t1","expect":{"rpc_error":{"code":"UNAVAILABLE"},"capture_watermark_slot":"wm"}}}
			]}`),
			want: "capture_watermark_slot on TRANSACTION requires ok_message carrying transaction.committed",
		},
		{
			name: "surrogate_duplicate_capture_auto_slot",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_EXECUTE_TX","unary":{"request":{"idempotency_key":{"capture_auto_slot":"k1"},"execute_tx":{}},"outcome":{"ok_unary":{"execute_tx":{}}}}}`+
					`,{"interaction_id":"i1","procedure":"RPC_PROCEDURE_EXECUTE_TX","unary":{"request":{"idempotency_key":{"capture_auto_slot":"k1"},"execute_tx":{}},"outcome":{"ok_unary":{"execute_tx":{}}}}}`,
			) + `}`),
			want: `capture_auto_slot: duplicate slot "k1"`,
		},
		{
			name: "transcript_differs_from_slot_undefined",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"a","unary_call":{"procedure":"RPC_PROCEDURE_EXECUTE_TX","request":{"idempotency_key":{"differs_from_slot":"k_undef"},"execute_tx":{}},"expect":{"ok_message":{"execute_tx":{}}}}}
			]}`),
			want: `differs_from_slot: slot "k_undef" is used before it is defined`,
		},
		{
			name: "close_bidi_already_closed",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"o","open_bidi":{"stream_id":"s1","procedure":"RPC_PROCEDURE_CONSUME"}},
				{"step_id":"c1","close_bidi":{"stream_id":"s1"}},
				{"step_id":"c2","close_bidi":{"stream_id":"s1"}}
			]}`),
			want: `stream "s1" is already closed`,
		},
		{
			name: "close_bidi_already_half_closed",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"o","open_bidi":{"stream_id":"s1","procedure":"RPC_PROCEDURE_CONSUME"}},
				{"step_id":"c1","close_bidi":{"stream_id":"s1","half_close_only":true}},
				{"step_id":"c2","close_bidi":{"stream_id":"s1","half_close_only":true}}
			]}`),
			want: `stream "s1" is already half-closed`,
		},
		{
			name: "matches_slot_missing_response_header_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(
				ddlInteraction("i0", ``)+
					`,{"interaction_id":"i1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","headers":{"matches_slot":"cv"},"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`,
			) + `,"client_transcript":[` + ddlCall("s0", "cv") + `,` + infoCall + `]}`),
			want: "does not emit x-osmia-catalog-version response header",
		},

		// Previously surviving mutation guards (Finding 11).
		{
			name: "unary_payload_procedure_mismatch",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"a","unary_call":{"procedure":"RPC_PROCEDURE_CONTROL","request":{"get_server_info":{}},"expect":{"ok_message":{"control":{}}}}}
			]}`),
			want: "payload does not match procedure RPC_PROCEDURE_CONTROL",
		},
		{
			name: "response_message_procedure_mismatch",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"a","unary_call":{"procedure":"RPC_PROCEDURE_CONTROL","request":{"control":{"sql":"PAUSE CONSUMER public.w"}},"expect":{"ok_message":{"get_server_info":{}}}}}
			]}`),
			want: "message does not match procedure RPC_PROCEDURE_CONTROL",
		},
		{
			name: "bidi_frame_procedure_mismatch",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"o","open_bidi":{"stream_id":"s1","procedure":"RPC_PROCEDURE_CONSUME"}},
				{"step_id":"s","send_bidi":{"stream_id":"s1","transaction":{"begin":{}}}}
			]}`),
			want: "frame does not match procedure RPC_PROCEDURE_CONSUME",
		},
		{
			name:  "exchange_unary_with_bidi_procedure",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_CONSUME","unary":{"outcome":{"rpc_error":{"code":"UNAVAILABLE"}}}}`) + `}`),
			want:  "unary exchange cannot be used with procedure RPC_PROCEDURE_CONSUME",
		},
		{
			name:  "exchange_server_stream_with_unary_procedure",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_CONTROL","server_stream":{"terminal":{"stream_eof":true}}}`) + `}`),
			want:  "server_stream exchange cannot be used with procedure RPC_PROCEDURE_CONTROL",
		},
		{
			name:  "exchange_bidi_with_unary_procedure",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_CONTROL","bidi_stream":{"steps":[`+termEOF+`]}}`) + `}`),
			want:  "bidi_stream exchange cannot be used with procedure RPC_PROCEDURE_CONTROL",
		},
		{
			name:  "duplicate_step_id",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[` + infoCall + `,` + infoCall + `]}`),
			want:  `duplicate step_id "a"`,
		},
		{
			name:  "duplicate_interaction_id",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(infoInteraction+`,`+infoInteraction) + `}`),
			want:  `duplicate interaction_id "i0"`,
		},
		{
			name: "duplicate_slot_capture",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[` +
				ddlCall("s0", "cv") + `,` + ddlCall("s1", "cv") + `]}`),
			want: `duplicate capture for slot "cv"`,
		},
		{
			name: "reserved_admin_token_redefinition",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realAuth + `,"client_transcript":[` +
				ddlCall("s0", "admin_token") + `]}`),
			want: `slot "admin_token" is reserved`,
		},
		{
			name:  "surrogate_differs_from_slot_undefined",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(`{"interaction_id":"i0","procedure":"RPC_PROCEDURE_EXECUTE_TX","unary":{"request":{"idempotency_key":{"differs_from_slot":"k_undef"},"execute_tx":{}},"outcome":{"ok_unary":{"execute_tx":{}}}}}`) + `}`),
			want:  `differs_from_slot: slot "k_undef" is used before capture_auto_slot`,
		},
		{
			name: "transcript_equals_slot_undefined",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"a","unary_call":{"procedure":"RPC_PROCEDURE_EXECUTE_TX","request":{"idempotency_key":{"equals_slot":"k_undef"},"execute_tx":{}},"expect":{"ok_message":{"execute_tx":{}}}}}
			]}`),
			want: `equals_slot: slot "k_undef" is used before it is defined`,
		},
		{
			name: "recv_bidi_after_stream_ended",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"o","open_bidi":{"stream_id":"s1","procedure":"RPC_PROCEDURE_CONSUME"}},
				{"step_id":"r1","recv_bidi":{"stream_id":"s1","expect":{"stream_eof":true}}},
				{"step_id":"r2","recv_bidi":{"stream_id":"s1","expect":{"stream_eof":true}}}
			]}`),
			want: `cannot receive on stream "s1" in state server-ended`,
		},
		{
			name: "open_bidi_already_open",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"o1","open_bidi":{"stream_id":"s1","procedure":"RPC_PROCEDURE_CONSUME"}},
				{"step_id":"o2","open_bidi":{"stream_id":"s1","procedure":"RPC_PROCEDURE_CONSUME"}}
			]}`),
			want: `stream "s1" is already open`,
		},
		{
			name: "capture_job_id_slot_wrong_procedure",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"a","unary_call":{"procedure":"RPC_PROCEDURE_CONTROL","request":{"control":{"sql":"PAUSE CONSUMER public.w"}},"expect":{"ok_message":{"start_job":{}},"capture_job_id_slot":"jid"}}}
			]}`),
			want: "capture_job_id_slot requires an ok_message carrying start_job",
		},
		{
			name: "capture_job_id_slot_non_ok",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"a","unary_call":{"procedure":"RPC_PROCEDURE_START_JOB","request":{"start_job":{"sql":"START JOB public.j"}},"expect":{"rpc_error":{"code":"UNAVAILABLE"},"capture_job_id_slot":"jid"}}}
			]}`),
			want: "capture_job_id_slot requires an ok_message carrying start_job",
		},
		{
			name: "forbidden_procedures_unspecified",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(infoInteraction) + `,"client_transcript":[
				{"step_id":"q","assert_quiescent":{"forbidden_procedures":["RPC_PROCEDURE_UNSPECIFIED"]}}
			]}`),
			want: "forbidden_procedures[0] must not be RPC_PROCEDURE_UNSPECIFIED",
		},
		{
			name: "assert_quiescent_on_real_server_invalid",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"client_transcript":[
				{"step_id":"q","assert_quiescent":{"forbidden_procedures":["RPC_PROCEDURE_EXTEND"]}}
			]}`),
			want: "assert_quiescent requires server_script.surrogate",
		},
		{
			name:  "error_claim_unspecified_condition",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realNoAuth + `,"error_claims":[{"reason":"TX_CONFLICT","condition":"RETRY_CONDITION_UNSPECIFIED","expected_retry":true}]}`),
			want:  "condition must not be RETRY_CONDITION_UNSPECIFIED",
		},
		{
			name: "test_service_call_without_real_server",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + surStrict(infoInteraction) + `,"client_transcript":[
				{"step_id":"t","test_service_call":{"get_clock":{}}}
			]}`),
			want: "requires server_script.real_in_memory",
		},
		{
			name: "freeze_requires_isolated_real_server",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realShared + `,"client_transcript":[
				{"step_id":"f","test_service_call":{"freeze_clock":{}}}
			]}`),
			want: "freeze_clock requires real_in_memory.isolated_process = true",
		},
		{
			name: "unfreeze_requires_isolated_real_server",
			suite: wrapSuite(`{"id":"sc","description":"d","server_script":` + realShared + `,"client_transcript":[
				{"step_id":"u","test_service_call":{"unfreeze_clock":{}}}
			]}`),
			want: "unfreeze_clock requires real_in_memory.isolated_process = true",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			manifest := tc.manifest
			if manifest == "" {
				manifest = minimalManifest(`["suites/s.json"]`, "")
			}
			writeFile(t, dir, "manifest.json", manifest)
			writeFile(t, dir, "suites/s.json", tc.suite)
			if tc.manifest != "" {
				writeFile(t, dir, "c.sql", "CREATE TABLE public.t (id INT64, PRIMARY KEY (id));")
			}
			problems, _, _, err := checkDirStructure(dir)
			if err != nil {
				t.Fatalf("checkDir: %v", err)
			}
			if tc.want == "" {
				if len(problems) != 0 {
					t.Fatalf("unexpected problems: %+v", problems)
				}
				return
			}
			assertHasProblem(t, problems, tc.want)
		})
	}
}

func TestRunRepoSpecAndExitCodes(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	repoSpec := filepath.Join("..", "..", "spec", "sdk-contract")
	if code := run([]string{repoSpec}, &stdout, &stderr); code != 0 {
		t.Fatalf("run(%s) = %d\nstdout:\n%s\nstderr:\n%s", repoSpec, code, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"a", "b"}, &stdout, &stderr); code != exitError {
		t.Fatalf("run(extra args) = %d, want %d", code, exitError)
	}

	badDir := t.TempDir()
	writeFile(t, badDir, "manifest.json", `{"schema_version": 99}`)
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{badDir}, &stdout, &stderr); code != exitBroken {
		t.Fatalf("run(badDir) = %d, want %d", code, exitBroken)
	}
}

func TestCheckDirSdkExpectationsValidationTable(t *testing.T) {
	t.Parallel()
	wrapSuite := func(sdkExp string) string {
		return `{"schema_version":1,"suite_id":"s","description":"d","scenarios":[{"id":"sc","description":"d","server_script":{"real_in_memory":{}},"sdk_expectations":` + sdkExp + `}]}`
	}
	validSHA := strings.Repeat("0a", 32)
	upperSHA := strings.Repeat("A", 64)
	shortSHA := strings.Repeat("0", 63)
	longSHA := strings.Repeat("0", 65)
	nonHexSHA := "g" + strings.Repeat("0", 63)
	entropy32 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))
	entropy31 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 31))
	entropy33 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 33))
	fp64 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 64))
	fp65 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 65))

	cases := []struct {
		name   string
		sdkExp string
		want   string
	}{
		// Positive cases.
		{
			name: "multi_op_slots_background_and_full_assertions_valid",
			sdkExp: `{
				"operations": [
					{
						"kind": "ExecuteTx",
						"background": true,
						"capture_watermark_slot": "wm1",
						"capture_job_id_slot": "job1",
						"capture_page_token_slot": "tok1",
						"capture_receipt_slot": "rec1",
						"entropy": "` + entropy32 + `",
						"lease_duration": "10s",
						"shutdown_grace": "5s",
						"clock_advance": "1s",
						"raw_param_inputs": { "tenant_id": " t1 ", "x": "42" },
						"client_id": "worker_1",
						"expect": {
							"expected_next_page_token": "p2",
							"expected_prev_page_token": "p0",
							"expected_watermark": "literal_wm",
							"expected_server_version": "1.2.3",
							"expected_feature_level": 2,
							"check_feature_level": true,
							"expected_generated_token": "tok_abc",
							"expected_token_sha256": "` + validSHA + `",
							"expected_matched_count": 3,
							"expected_changed_count": 2,
							"check_counts": true,
							"expected_returned_row_indices": [0, 2],
							"expected_row_errors": [{ "row_index": 1, "reason": "UNIQUE_VIOLATION" }],
							"expected_job_state": "SUCCEEDED",
							"expected_changed": true,
							"check_changed": true,
							"expected_control_count": 1,
							"check_control_count": true,
							"expect_non_empty_job_id": true,
							"expected_idempotency_fingerprint": "` + fp64 + `",
							"expected_deliver_count": 2,
							"expected_max_deliver": 5,
							"expected_is_last_attempt": true,
							"check_is_last_attempt": true,
							"expected_column_types": ["public.money"],
							"expect_non_nil_empty_collections": true,
							"check_rows": true,
							"check_callback_runs": true,
							"check_replayed": true,
							"expected_result_count": 2,
							"check_result_count": true
						}
					},
					{
						"kind": "Watch",
						"after_watermark": "$slot:wm1",
						"min_watermark": "$slot:wm1",
						"page_token": "$slot:tok1",
						"job_id": "$slot:job1",
						"receipt": "$slot:rec1",
						"expect": {
							"expected_watermark": "$slot:wm1",
							"expect_empty_next_page_token": true,
							"expect_empty_prev_page_token": true,
							"check_feature_level": true,
							"check_counts": true,
							"check_changed": true,
							"check_control_count": true,
							"check_is_last_attempt": true,
							"check_result_count": true
						}
					}
				]
			}`,
		},
		{
			name: "multi_op_non_final_expect_with_outcome_referencing_slot_valid",
			sdkExp: `{
				"operations": [
					{
						"kind": "ExecuteTx",
						"capture_watermark_slot": "wm1",
						"expect": { "expected_callback_runs": 2, "expected_replayed": true, "expected_rows": [{}] }
					},
					{
						"kind": "Watch",
						"after_watermark": "$slot:wm1"
					}
				],
				"outcome": {
					"expected_watermark": "$slot:wm1",
					"expect_non_empty_watermark": false
				}
			}`,
		},
		{
			name: "single_op_capture_referenced_by_outcome_valid",
			sdkExp: `{
				"operation": {
					"kind": "ExecuteTx",
					"capture_watermark_slot": "wm1"
				},
				"outcome": {
					"expected_watermark": "$slot:wm1"
				}
			}`,
		},
		{
			name: "literal_inputs_and_non_empty_watermark_valid",
			sdkExp: `{
				"operation": {
					"kind": "Watch",
					"after_watermark": "wm_literal",
					"min_watermark": "wm_literal",
					"page_token": "pt_literal",
					"job_id": "job_literal",
					"receipt": "rec_literal"
				},
				"outcome": {
					"expect_non_empty_watermark": true
				}
			}`,
		},
		{
			name:   "real_server_connect_op_valid",
			sdkExp: `{"operation":{"kind":"Connect"}}`,
		},

		// Driver step invariants.
		{
			name:   "driver_step_unset",
			sdkExp: `{"driver_steps":[{}]}`,
			want:   "sdk_expectations.driver_steps[0].step must be set",
		},
		{
			name:   "driver_step_advance_sdk_clock_zero",
			sdkExp: `{"driver_steps":[{"advance_sdk_clock":"0s"}]}`,
			want:   "advance_sdk_clock must be positive",
		},
		{
			name:   "driver_step_advance_until_step_zero",
			sdkExp: `{"driver_steps":[{"advance_until_next_rpc":{"step":"0s","max_total":"1s"}}]}`,
			want:   "advance_until_next_rpc requires step > 0 and max_total >= step",
		},
		{
			name:   "driver_step_advance_until_max_lt_step",
			sdkExp: `{"driver_steps":[{"advance_until_next_rpc":{"step":"2s","max_total":"1s"}}]}`,
			want:   "advance_until_next_rpc requires step > 0 and max_total >= step",
		},
		{
			name:   "driver_step_advance_until_equal_valid",
			sdkExp: `{"driver_steps":[{"advance_until_next_rpc":{"step":"1s","max_total":"1s"}}]}`,
		},
		{
			name:   "driver_step_await_empty_gate",
			sdkExp: `{"driver_steps":[{"await_handler_gate":""}]}`,
			want:   "await_handler_gate must not be empty",
		},
		{
			name:   "driver_step_assert_quiescent_negative",
			sdkExp: `{"driver_steps":[{"assert_quiescent":{"advance_sdk_clock":"-1s"}}]}`,
			want:   "assert_quiescent.advance_sdk_clock must not be negative",
		},
		{
			name:   "driver_step_assert_quiescent_zero_valid",
			sdkExp: `{"driver_steps":[{"assert_quiescent":{"advance_sdk_clock":"0s"}}]}`,
		},
		{
			name:   "driver_step_assert_quiescent_unspecified_proc",
			sdkExp: `{"driver_steps":[{"assert_quiescent":{"forbidden_procedures":["RPC_PROCEDURE_UNSPECIFIED"]}}]}`,
			want:   "forbidden_procedures[0] must not be RPC_PROCEDURE_UNSPECIFIED",
		},

		// Mutual exclusion and operation structure.
		{
			name:   "operation_and_operations_mutually_exclusive",
			sdkExp: `{"operation":{"kind":"ExecuteTx"},"operations":[{"kind":"QueryPage"}]}`,
			want:   "sdk_expectations.operation and sdk_expectations.operations are mutually exclusive",
		},
		{
			name:   "single_operation_empty_kind",
			sdkExp: `{"operation":{}}`,
			want:   "sdk_expectations.operation.kind must not be empty",
		},
		{
			name:   "operations_empty_kind",
			sdkExp: `{"operations":[{"kind":"   "}]}`,
			want:   "sdk_expectations.operations[0].kind must not be empty",
		},
		{
			name:   "single_operation_background_forbidden",
			sdkExp: `{"operation":{"kind":"Consume","background":true}}`,
			want:   "sdk_expectations.operation.background must be false on a single operation",
		},
		{
			name:   "last_operation_background_forbidden",
			sdkExp: `{"operations":[{"kind":"ExecuteTx"},{"kind":"Consume","background":true}]}`,
			want:   "sdk_expectations.operations[1].background must be false on the last operation",
		},
		{
			name:   "last_operation_expect_and_outcome_forbidden",
			sdkExp: `{"operations":[{"kind":"ExecuteTx"},{"kind":"Watch","expect":{"check_counts":true}}],"outcome":{"check_counts":true}}`,
			want:   "sdk_expectations.operations[1].expect must not be set on the last operation when sdk_expectations.outcome is set",
		},
		{
			name:   "single_operation_expect_forbidden",
			sdkExp: `{"operation":{"kind":"ExecuteTx","expect":{"check_counts":true}}}`,
			want:   "sdk_expectations.operation.expect must not be set on a single operation; use sdk_expectations.outcome",
		},

		// SDK-expectation slot capture validation.
		{
			name:   "capture_whitespace_slot_name",
			sdkExp: `{"operations":[{"kind":"ExecuteTx","capture_watermark_slot":"   "}]}`,
			want:   `capture_watermark_slot: invalid slot name "   "`,
		},
		{
			name:   "capture_slot_prefix_in_name",
			sdkExp: `{"operations":[{"kind":"ExecuteTx","capture_job_id_slot":"$slot:job1"}]}`,
			want:   `capture_job_id_slot: invalid slot name "$slot:job1"`,
		},
		{
			name:   "capture_duplicate_same_kind",
			sdkExp: `{"operations":[{"kind":"ExecuteTx","capture_watermark_slot":"wm1"},{"kind":"ExecuteTx","capture_watermark_slot":"wm1"}]}`,
			want:   `capture_watermark_slot: duplicate capture for slot "wm1"`,
		},
		{
			name:   "capture_redefined_conflicting_kind",
			sdkExp: `{"operations":[{"kind":"ExecuteTx","capture_watermark_slot":"s1","capture_page_token_slot":"s1"}]}`,
			want:   `capture_page_token_slot: slot "s1" redefined with kind page_token (previously watermark)`,
		},
		{
			name:   "capture_receipt_slot_invalid_name",
			sdkExp: `{"operations":[{"kind":"Consume","capture_receipt_slot":"bad name"}]}`,
			want:   `capture_receipt_slot: invalid slot name "bad name"`,
		},

		// SDK-expectation slot reference validation (define-before-use + kind).
		{
			name:   "ref_empty_slot_name",
			sdkExp: `{"operations":[{"kind":"Watch","after_watermark":"$slot:"}]}`,
			want:   "after_watermark: empty slot reference",
		},
		{
			name:   "ref_after_watermark_undefined",
			sdkExp: `{"operations":[{"kind":"Watch","after_watermark":"$slot:wm1"}]}`,
			want:   `after_watermark: slot "wm1" is used before it is defined`,
		},
		{
			name:   "ref_after_watermark_wrong_kind",
			sdkExp: `{"operations":[{"kind":"StartJob","capture_job_id_slot":"j1"},{"kind":"Watch","after_watermark":"$slot:j1"}]}`,
			want:   `after_watermark: slot "j1" has kind job_id, want watermark`,
		},
		{
			name:   "ref_min_watermark_wrong_kind",
			sdkExp: `{"operations":[{"kind":"StartJob","capture_job_id_slot":"j1"},{"kind":"QueryPage","min_watermark":"$slot:j1"}]}`,
			want:   `min_watermark: slot "j1" has kind job_id, want watermark`,
		},
		{
			name:   "ref_page_token_wrong_kind",
			sdkExp: `{"operations":[{"kind":"ExecuteTx","capture_watermark_slot":"wm1"},{"kind":"QueryPage","page_token":"$slot:wm1"}]}`,
			want:   `page_token: slot "wm1" has kind watermark, want page_token`,
		},
		{
			name:   "ref_job_id_wrong_kind",
			sdkExp: `{"operations":[{"kind":"QueryPage","capture_page_token_slot":"p1"},{"kind":"WaitJob","job_id":"$slot:p1"}]}`,
			want:   `job_id: slot "p1" has kind page_token, want job_id`,
		},
		{
			name:   "ref_receipt_wrong_kind",
			sdkExp: `{"operations":[{"kind":"ExecuteTx","capture_watermark_slot":"wm1"},{"kind":"ExtendScheduled","receipt":"$slot:wm1"}]}`,
			want:   `receipt: slot "wm1" has kind watermark, want receipt`,
		},
		{
			name:   "ref_op_expect_cannot_reference_same_op_capture",
			sdkExp: `{"operations":[{"kind":"ExecuteTx","capture_watermark_slot":"wm1","expect":{"expected_watermark":"$slot:wm1"}}]}`,
			want:   `sdk_expectations.operations[0].expect.expected_watermark: slot "wm1" is used before it is defined`,
		},
		{
			name:   "ref_outcome_expected_watermark_undefined",
			sdkExp: `{"outcome":{"expected_watermark":"$slot:missing"}}`,
			want:   `sdk_expectations.outcome.expected_watermark: slot "missing" is used before it is defined`,
		},
		{
			name:   "ref_outcome_expected_watermark_wrong_kind",
			sdkExp: `{"operation":{"kind":"StartJob","capture_job_id_slot":"j1"},"outcome":{"expected_watermark":"$slot:j1"}}`,
			want:   `sdk_expectations.outcome.expected_watermark: slot "j1" has kind job_id, want watermark`,
		},

		// Field-level invariants on SdkOperation.
		{
			name:   "entropy_wrong_length_short",
			sdkExp: `{"operation":{"kind":"GenerateStaticToken","entropy":"` + entropy31 + `"}}`,
			want:   "entropy must be 32 bytes when set, got 31",
		},
		{
			name:   "entropy_wrong_length_long",
			sdkExp: `{"operation":{"kind":"GenerateStaticToken","entropy":"` + entropy33 + `"}}`,
			want:   "entropy must be 32 bytes when set, got 33",
		},
		{
			name:   "lease_duration_zero",
			sdkExp: `{"operation":{"kind":"ExtendScheduled","lease_duration":"0s"}}`,
			want:   "lease_duration must be positive",
		},
		{
			name:   "shutdown_grace_negative",
			sdkExp: `{"operation":{"kind":"Consume","shutdown_grace":"-1s"}}`,
			want:   "shutdown_grace must be positive",
		},
		{
			name:   "clock_advance_zero",
			sdkExp: `{"operation":{"kind":"AdvanceClock","clock_advance":"0s"}}`,
			want:   "clock_advance must be positive",
		},
		{
			name:   "raw_param_inputs_empty_key",
			sdkExp: `{"operation":{"kind":"QueryPage","raw_param_inputs":{"":"v"}}}`,
			want:   "raw_param_inputs must not contain an empty key",
		},

		// Field-level invariants on SdkOutcomeAssertion (both outcome and per-op expect).
		{
			name:   "per_op_expect_validated_via_shared_helper",
			sdkExp: `{"operations":[{"kind":"QueryPage","expect":{"expect_empty_next_page_token":true,"expected_next_page_token":"p2"}}]}`,
			want:   "sdk_expectations.operations[0].expect.expect_empty_next_page_token cannot be true when expected_next_page_token is set",
		},
		{
			name:   "per_op_expect_expected_error_ok",
			sdkExp: `{"operations":[{"kind":"ExecuteTx","expect":{"expected_error":{"code":"OK"}}}]}`,
			want:   "sdk_expectations.operations[0].expect.expected_error.code must not be OK",
		},
		{
			name:   "expect_empty_next_page_token_conflict",
			sdkExp: `{"outcome":{"expect_empty_next_page_token":true,"expected_next_page_token":"tok"}}`,
			want:   "expect_empty_next_page_token cannot be true when expected_next_page_token is set",
		},
		{
			name:   "expect_empty_prev_page_token_conflict",
			sdkExp: `{"outcome":{"expect_empty_prev_page_token":true,"expected_prev_page_token":"tok"}}`,
			want:   "expect_empty_prev_page_token cannot be true when expected_prev_page_token is set",
		},
		{
			name:   "expect_non_empty_watermark_conflict",
			sdkExp: `{"outcome":{"expect_non_empty_watermark":true,"expected_watermark":"wm"}}`,
			want:   "expect_non_empty_watermark cannot be true when expected_watermark is set",
		},
		{
			name:   "expected_feature_level_without_check_flag",
			sdkExp: `{"outcome":{"expected_feature_level":1}}`,
			want:   "expected_feature_level requires check_feature_level = true",
		},
		{
			name:   "expected_matched_count_without_check_flag",
			sdkExp: `{"outcome":{"expected_matched_count":1}}`,
			want:   "expected_matched_count and expected_changed_count require check_counts = true",
		},
		{
			name:   "expected_changed_count_without_check_flag",
			sdkExp: `{"outcome":{"expected_changed_count":1}}`,
			want:   "expected_matched_count and expected_changed_count require check_counts = true",
		},
		{
			name:   "expected_changed_without_check_flag",
			sdkExp: `{"outcome":{"expected_changed":true}}`,
			want:   "expected_changed requires check_changed = true",
		},
		{
			name:   "expected_control_count_without_check_flag",
			sdkExp: `{"outcome":{"expected_control_count":1}}`,
			want:   "expected_control_count requires check_control_count = true",
		},
		{
			name:   "expected_is_last_attempt_without_check_flag",
			sdkExp: `{"outcome":{"expected_is_last_attempt":true}}`,
			want:   "expected_is_last_attempt requires check_is_last_attempt = true",
		},
		{
			name:   "expected_result_count_without_check_flag",
			sdkExp: `{"outcome":{"expected_result_count":1}}`,
			want:   "expected_result_count requires check_result_count = true",
		},
		{
			name:   "expected_token_sha256_uppercase",
			sdkExp: `{"outcome":{"expected_token_sha256":"` + upperSHA + `"}}`,
			want:   "expected_token_sha256 must be 64 lowercase hexadecimal characters",
		},
		{
			name:   "expected_token_sha256_short",
			sdkExp: `{"outcome":{"expected_token_sha256":"` + shortSHA + `"}}`,
			want:   "expected_token_sha256 must be 64 lowercase hexadecimal characters",
		},
		{
			name:   "expected_token_sha256_long",
			sdkExp: `{"outcome":{"expected_token_sha256":"` + longSHA + `"}}`,
			want:   "expected_token_sha256 must be 64 lowercase hexadecimal characters",
		},
		{
			name:   "expected_token_sha256_non_hex",
			sdkExp: `{"outcome":{"expected_token_sha256":"` + nonHexSHA + `"}}`,
			want:   "expected_token_sha256 must be 64 lowercase hexadecimal characters",
		},
		{
			name:   "expected_idempotency_fingerprint_too_long",
			sdkExp: `{"outcome":{"expected_idempotency_fingerprint":"` + fp65 + `"}}`,
			want:   "expected_idempotency_fingerprint must be at most 64 bytes, got 65",
		},
		{
			name:   "expected_row_errors_empty_reason",
			sdkExp: `{"outcome":{"expected_row_errors":[{"row_index":0,"reason":"  "}]}}`,
			want:   "expected_row_errors[0].reason must not be empty",
		},
		{
			name:   "expected_column_types_empty_element",
			sdkExp: `{"outcome":{"expected_column_types":["public.money",""]}}`,
			want:   "expected_column_types[1] must not be empty",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			writeFile(t, dir, "manifest.json", minimalManifest(`["suites/s.json"]`, ""))
			writeFile(t, dir, "suites/s.json", wrapSuite(tc.sdkExp))
			problems, _, _, err := checkDirStructure(dir)
			if err != nil {
				t.Fatalf("checkDir: %v", err)
			}
			if tc.want == "" {
				if len(problems) != 0 {
					t.Fatalf("unexpected problems: %+v", problems)
				}
				return
			}
			assertHasProblem(t, problems, tc.want)
		})
	}
}

func TestCheckScenarioSdkExpectationsStructInvariants(t *testing.T) {
	t.Parallel()
	t.Run("nil_operation_in_operations", func(t *testing.T) {
		t.Parallel()
		sc := &contractv1.Scenario{
			Id:           "nil_op",
			Description:  "d",
			ServerScript: &contractv1.ServerScript{Backend: &contractv1.ServerScript_RealInMemory{RealInMemory: &contractv1.RealServerSetup{}}},
			SdkExpectations: &contractv1.SdkExpectations{
				Operations: []*contractv1.SdkOperation{nil},
			},
		}
		problems := checkScenario("suites/s.json", 0, sc, map[scenarioID]relPath{})
		assertHasProblem(t, problems, "sdk_expectations.operations[0] must not be nil")
	})

	t.Run("invalid_protobuf_duration", func(t *testing.T) {
		t.Parallel()
		sc := &contractv1.Scenario{
			Id:           "bad_dur",
			Description:  "d",
			ServerScript: &contractv1.ServerScript{Backend: &contractv1.ServerScript_RealInMemory{RealInMemory: &contractv1.RealServerSetup{}}},
			SdkExpectations: &contractv1.SdkExpectations{
				Operation: &contractv1.SdkOperation{
					Kind:          "ExtendScheduled",
					LeaseDuration: &durationpb.Duration{Seconds: 1, Nanos: -1},
				},
			},
		}
		problems := checkScenario("suites/s.json", 0, sc, map[scenarioID]relPath{})
		assertHasProblem(t, problems, "sdk_expectations.operation.lease_duration must be a valid positive duration")
	})

	t.Run("transcript_slot_isolated_from_sdk_slot", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeFile(t, dir, "manifest.json", minimalManifest(`["suites/s.json"]`, ""))
		writeFile(t, dir, "suites/s.json", `{
			"schema_version": 1,
			"suite_id": "s",
			"description": "d",
			"scenarios": [{
				"id": "isolated_slots",
				"description": "d",
				"server_script": { "real_in_memory": {} },
				"client_transcript": [{
					"step_id": "tx",
					"unary_call": {
						"procedure": "RPC_PROCEDURE_EXECUTE_TX",
						"request": { "execute_tx": {} },
						"expect": { "ok_message": { "execute_tx": {} }, "capture_watermark_slot": "wm_tx" }
					}
				}],
				"sdk_expectations": {
					"operations": [{
						"kind": "Watch",
						"after_watermark": "$slot:wm_tx"
					}]
				}
			}]
		}`)
		problems, _, _, err := checkDirStructure(dir)
		if err != nil {
			t.Fatalf("checkDir: %v", err)
		}
		assertHasProblem(t, problems, `after_watermark: slot "wm_tx" is used before it is defined`)
	})
}

func TestCheckDirSurrogateHandshakeRule(t *testing.T) {
	t.Parallel()
	execInteraction := `{"interaction_id":"tx1","procedure":"RPC_PROCEDURE_EXECUTE_TX","unary":{"request":{"execute_tx":{}},"outcome":{"ok_unary":{"execute_tx":{}}}}}`
	infoRequired := `{"interaction_id":"info1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`
	infoOptional := `{"interaction_id":"info1","procedure":"RPC_PROCEDURE_GET_SERVER_INFO","optional":true,"unary":{"request":{"get_server_info":{}},"outcome":{"ok_unary":{"get_server_info":{}}}}}`
	wrapSurrogate := func(interactions, sdkExp string) string {
		expField := ""
		if sdkExp != "" {
			expField = `,"sdk_expectations":` + sdkExp
		}
		return `{"schema_version":1,"suite_id":"s","description":"d","scenarios":[{"id":"sc","description":"d","server_script":{"surrogate":{"match_mode":"SURROGATE_MATCH_MODE_STRICT_ORDER","interactions":[` + interactions + `]}}` + expField + `}]}`
	}

	const (
		wantMissing  = "surrogate.interactions must include RPC_PROCEDURE_GET_SERVER_INFO"
		wantOptional = "RPC_PROCEDURE_GET_SERVER_INFO must be omitted or optional = true for ordinary operations"
	)

	cases := []struct {
		name         string
		interactions string
		sdkExp       string
		want         string
	}{
		{
			name:         "ordinary_single_op_optional_get_server_info_valid",
			interactions: infoOptional + `,` + execInteraction,
			sdkExp:       `{"operation":{"kind":"ExecuteTx"}}`,
		},
		{
			name:         "ordinary_single_op_omitted_get_server_info_valid",
			interactions: execInteraction,
			sdkExp:       `{"operation":{"kind":"ExecuteTx"}}`,
		},
		{
			name:         "required_feature_level_with_get_server_info_valid",
			interactions: infoRequired + `,` + execInteraction,
			sdkExp:       `{"client_options":{"required_feature_level":2},"operation":{"kind":"ExecuteTx"}}`,
		},
		{
			name:         "connect_op_with_get_server_info_valid",
			interactions: infoRequired,
			sdkExp:       `{"operation":{"kind":"Connect"}}`,
		},
		{
			name:         "get_server_info_op_with_get_server_info_valid",
			interactions: infoRequired,
			sdkExp:       `{"operation":{"kind":"GetServerInfo"}}`,
		},
		{
			name:         "transcript_only_surrogate_mandatory_get_server_info_valid",
			interactions: infoRequired,
		},
		{
			name:         "driver_steps_only_surrogate_mandatory_get_server_info_valid",
			interactions: infoRequired,
			sdkExp:       `{"driver_steps":[{"await_handler_gate":"g1"}]}`,
		},
		{
			name:         "required_feature_level_missing_get_server_info_invalid",
			interactions: execInteraction,
			sdkExp:       `{"client_options":{"required_feature_level":1},"operation":{"kind":"ExecuteTx"}}`,
			want:         wantMissing,
		},
		{
			name:         "connect_op_missing_get_server_info_invalid",
			interactions: execInteraction,
			sdkExp:       `{"operation":{"kind":"Connect"}}`,
			want:         wantMissing,
		},
		{
			name:         "get_server_info_op_missing_get_server_info_invalid",
			interactions: execInteraction,
			sdkExp:       `{"operation":{"kind":"GetServerInfo"}}`,
			want:         wantMissing,
		},
		{
			name:         "operations_first_get_server_info_missing_invalid",
			interactions: execInteraction,
			sdkExp:       `{"operations":[{"kind":"GetServerInfo"},{"kind":"ExecuteTx"}]}`,
			want:         wantMissing,
		},
		{
			name:         "ordinary_single_op_mandatory_get_server_info_invalid",
			interactions: infoRequired + `,` + execInteraction,
			sdkExp:       `{"operation":{"kind":"ExecuteTx"}}`,
			want:         wantOptional,
		},
		{
			name:         "ordinary_operations_first_exec_mandatory_get_server_info_invalid",
			interactions: infoRequired + `,` + execInteraction,
			sdkExp:       `{"operations":[{"kind":"ExecuteTx"},{"kind":"GetServerInfo"}]}`,
			want:         wantOptional,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			writeFile(t, dir, "manifest.json", minimalManifest(`["suites/s.json"]`, ""))
			writeFile(t, dir, "suites/s.json", wrapSurrogate(tc.interactions, tc.sdkExp))
			problems, _, _, err := checkDirStructure(dir)
			if err != nil {
				t.Fatalf("checkDir: %v", err)
			}
			if tc.want == "" {
				if len(problems) != 0 {
					t.Fatalf("unexpected problems: %+v", problems)
				}
				return
			}
			assertHasProblem(t, problems, tc.want)
		})
	}
}

func loadRepoLoadedSuites(t *testing.T) []loadedSuite {
	t.Helper()
	repoSpec := filepath.Join("..", "..", "spec", "sdk-contract")
	problems, suites, ok, err := checkDirStructure(repoSpec)
	if err != nil {
		t.Fatalf("checkDirStructure(%s): %v", repoSpec, err)
	}
	if !ok {
		t.Fatalf("checkDirStructure(%s) could not decode all suites: %+v", repoSpec, problems)
	}
	if len(problems) != 0 {
		t.Fatalf("checkDirStructure(%s) unexpected problems: %+v", repoSpec, problems)
	}
	return suites
}

func cloneLoadedSuites(suites []loadedSuite) []loadedSuite {
	out := make([]loadedSuite, len(suites))
	for i, ls := range suites {
		out[i] = loadedSuite{
			file:  ls.file,
			suite: proto.Clone(ls.suite).(*contractv1.ContractSuite),
		}
	}
	return out
}

func findScenario(t *testing.T, suites []loadedSuite, id string) (loadedSuite, *contractv1.Scenario) {
	t.Helper()
	for _, ls := range suites {
		for _, sc := range ls.suite.GetScenarios() {
			if sc.GetId() == id {
				return ls, sc
			}
		}
	}
	t.Fatalf("scenario %q not found", id)
	return loadedSuite{}, nil
}

func removeScenario(suites []loadedSuite, id string) []loadedSuite {
	cloned := cloneLoadedSuites(suites)
	for i := range cloned {
		scs := cloned[i].suite.GetScenarios()
		filtered := make([]*contractv1.Scenario, 0, len(scs))
		for _, sc := range scs {
			if sc.GetId() != id {
				filtered = append(filtered, sc)
			}
		}
		cloned[i].suite.Scenarios = filtered
	}
	return cloned
}

func TestCheckCoverageRejectsDroppingAnyRequiredScenarioOrShape(t *testing.T) {
	t.Parallel()
	base := loadRepoLoadedSuites(t)
	if problems := checkCoverage(base); len(problems) != 0 {
		t.Fatalf("base repo coverage failed: %+v", problems)
	}

	// Dropping any single scenario that uniquely covers a defs/reasons row,
	// code_fallback entry, or RPC-kind condition must fail coverage verification
	// (using retry_matrix alone so scenarios also duplicated in proof_foundation
	// cannot mask a missing entry in retry_matrix).
	retryFile, retrySuite := findLoadedSuiteByID(t, base, "retry_matrix")
	retryOnly := []loadedSuite{{file: retryFile, suite: retrySuite}}
	if problems := checkCoverage(retryOnly); len(problems) != 0 {
		t.Fatalf("retry_matrix alone failed checkCoverage: %+v", problems)
	}
	for _, sc := range retrySuite.GetScenarios() {
		if len(sc.GetErrorClaims()) == 0 {
			continue
		}
		t.Run("drop_"+sc.GetId(), func(t *testing.T) {
			t.Parallel()
			mutated := removeScenario(retryOnly, sc.GetId())
			problems := checkCoverage(mutated)
			if len(problems) == 0 {
				t.Fatalf("dropping scenario %q still passed checkCoverage", sc.GetId())
			}
		})
	}

	t.Run("drop_all_other_code_fallback", func(t *testing.T) {
		t.Parallel()
		mutated := removeScenario(base, "other_fallback_data_loss_omit_no_retry")
		mutated = removeScenario(mutated, "other_fallback_data_loss_unknown_reason_no_retry")
		mutated = removeScenario(mutated, "other_fallback_permission_denied_mismatch_no_retry")
		assertHasProblem(t, checkCoverage(mutated), "missing error coverage for other_code_fallback")
	})

	t.Run("drop_all_omit_error_info_fallbacks", func(t *testing.T) {
		t.Parallel()
		mutated := cloneLoadedSuites(base)
		for _, ls := range mutated {
			for _, sc := range ls.suite.GetScenarios() {
				if isFallbackScenarioWithShape(sc, shapeOmitErrorInfo) {
					sc.ErrorClaims = nil
				}
			}
		}
		assertHasProblem(t, checkCoverage(mutated), "missing fallback coverage for code_fallback aborted with unlisted error shape omit_error_info")
	})

	t.Run("drop_all_unknown_reason_fallbacks", func(t *testing.T) {
		t.Parallel()
		mutated := cloneLoadedSuites(base)
		for _, ls := range mutated {
			for _, sc := range ls.suite.GetScenarios() {
				if isFallbackScenarioWithShape(sc, shapeUnknownReason) {
					sc.ErrorClaims = nil
				}
			}
		}
		assertHasProblem(t, checkCoverage(mutated), "missing fallback coverage for code_fallback aborted with unlisted error shape unknown_reason")
	})

	t.Run("drop_all_mismatched_code_reason_fallbacks", func(t *testing.T) {
		t.Parallel()
		mutated := cloneLoadedSuites(base)
		for _, ls := range mutated {
			for _, sc := range ls.suite.GetScenarios() {
				if isFallbackScenarioWithShape(sc, shapeMismatchedPair) {
					sc.ErrorClaims = nil
				}
			}
		}
		assertHasProblem(t, checkCoverage(mutated), "missing fallback coverage for code_fallback aborted with unlisted error shape mismatched_code_reason")
	})
}

func findLoadedSuiteByID(t *testing.T, suites []loadedSuite, id string) (relPath, *contractv1.ContractSuite) {
	t.Helper()
	for _, ls := range suites {
		if ls.suite.GetSuiteId() == id {
			return ls.file, ls.suite
		}
	}
	t.Fatalf("suite %q not found", id)
	return "", nil
}

func isFallbackScenarioWithShape(sc *contractv1.Scenario, want unlistedShape) bool {
	if len(sc.GetErrorClaims()) == 0 {
		return false
	}
	isFallback := false
	for _, cl := range sc.GetErrorClaims() {
		switch cl.GetTarget().(type) {
		case *contractv1.ErrorCoverageClaim_CodeFallback, *contractv1.ErrorCoverageClaim_OtherFallback:
			isFallback = true
		}
	}
	if !isFallback {
		return false
	}
	u := loadReasonsUniverse()
	for _, a := range extractObservedAttempts(sc) {
		s, ok := a.surrogate.Get()
		if !ok {
			continue
		}
		se, isErr := s.terminal.(surrRPCError)
		if !isErr {
			continue
		}
		if sh, err := u.classifyUnlisted(se.err); err == nil && sh == want {
			return true
		}
	}
	return false
}

func TestCheckCoverageRejectsSelfCertificationMutations(t *testing.T) {
	t.Parallel()
	base := loadRepoLoadedSuites(t)

	cases := []struct {
		name   string
		mutate func(t *testing.T, suites []loadedSuite)
		want   string
	}{
		{
			name: "retry_true_with_single_attempt",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_with_key_retry")
				sc.ServerScript.GetSurrogate().Interactions = sc.ServerScript.GetSurrogate().Interactions[:1]
				sc.ClientTranscript = sc.ClientTranscript[:1]
			},
			want: "expected_retry = true but client_transcript has no subsequent retry attempt",
		},
		{
			name: "with_idempotency_key_transcript_slot_not_reused",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_with_key_retry")
				sc.ClientTranscript[1].GetUnaryCall().IdempotencyKeySlot = "k2"
			},
			want: "does not reuse the same idempotency_key slot or value",
		},
		{
			name: "with_idempotency_key_surrogate_not_equals_slot",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_with_key_retry")
				sc.ServerScript.GetSurrogate().Interactions[1].GetUnary().GetRequest().IdempotencyKey = &contractv1.KeyExpectation{
					Rule: &contractv1.KeyExpectation_DiffersFromSlot{DiffersFromSlot: "k1"},
				}
			},
			want: `surrogate retry must check equals_slot "k1"`,
		},
		{
			name: "query_after_first_row_zero_frames",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				sc.ClientTranscript[0].GetServerStreamCall().ExpectFrames = nil
			},
			want: "QUERY_AFTER_FIRST_ROW requires at least one row frame before error in client_transcript",
		},
		{
			name: "query_after_first_row_columns_only_frame",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				sc.ClientTranscript[0].GetServerStreamCall().ExpectFrames[0].GetQuery().Rows = nil
			},
			want: "QUERY_AFTER_FIRST_ROW requires at least one row frame before error in client_transcript",
		},
		{
			name: "query_after_first_row_surrogate_zero_rows",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetServerStream().Frames[0].GetQuery().Rows = nil
			},
			want: "QUERY_AFTER_FIRST_ROW requires at least one row frame before error in surrogate script",
		},
		{
			name: "query_after_first_row_missing_expected_rows",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				sc.SdkExpectations.Outcome.ExpectedRows = nil
			},
			want: "expected_rows count = 0, want 1",
		},
		{
			name: "query_before_first_row_emits_frame",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_before_first_row_retry")
				_, afterSc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				fr := proto.Clone(afterSc.ClientTranscript[0].GetServerStreamCall().ExpectFrames[0]).(*contractv1.SurrogateResponseMessage)
				sc.ClientTranscript[0].GetServerStreamCall().ExpectFrames = []*contractv1.SurrogateResponseMessage{fr}
			},
			want: "QUERY_BEFORE_FIRST_ROW must emit zero frames before error in client_transcript",
		},
		{
			name: "code_fallback_backed_by_tcp_close_disconnect",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_with_key_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome = &contractv1.SurrogateTerminal{
					Result: &contractv1.SurrogateTerminal_Disconnect{
						Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_TCP_CLOSE},
					},
				}
			},
			want: "TransportDisconnectSpec instead of RpcErrorSpec",
		},
		{
			name: "other_fallback_backed_by_http2_rst_stream_disconnect",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "other_fallback_data_loss_omit_no_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome = &contractv1.SurrogateTerminal{
					Result: &contractv1.SurrogateTerminal_Disconnect{
						Disconnect: &contractv1.TransportDisconnectSpec{Mode: contractv1.DisconnectMode_DISCONNECT_MODE_HTTP2_RST_STREAM},
					},
				}
			},
			want: "TransportDisconnectSpec instead of RpcErrorSpec",
		},
		{
			name: "code_fallback_bare_deadline_exceeded_is_listed_row",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_deadline_exceeded_unknown_execute_tx_with_key_retry")
				spec := sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().GetOutcome().GetRpcError()
				spec.OmitErrorInfo = true
				spec.Reason = ""
				spec.Domain = ""
				spec.Metadata = nil
			},
			want: "matches a listed code-only error row, not a fallback",
		},
		{
			name: "non_retry_error_info_omits_expect_metadata_preserved",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.SdkExpectations.Outcome.ExpectMetadataPreserved = false
			},
			want: "requires sdk_expectations.outcome.expect_metadata_preserved = true",
		},
		{
			name: "non_retry_error_info_drops_outcome_metadata",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.SdkExpectations.Outcome.ExpectedError.Metadata = nil
			},
			want: "expected_error metadata does not match injected error metadata",
		},
		{
			name: "with_token_callback_same_authorization_header",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unauthenticated_with_callback_retry")
				sc.ClientTranscript[1].BearerTokenSlot = sc.ClientTranscript[0].BearerTokenSlot
			},
			want: "must send a different authorization header",
		},
		{
			name: "watch_reconnect_drops_after_watermark",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_leader_unavailable_watch_reconnect")
				sc.ClientTranscript[1].GetServerStreamCall().GetRequest().GetWatch().AfterWatermark = ""
			},
			want: `must preserve after_watermark "w1"`,
		},
		{
			name: "consume_reconnect_credit_before_subscribed",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_leader_unavailable_consume_reconnect")
				// Swap sub_2 (index 6) and credit_2 (index 7).
				sc.ClientTranscript[6], sc.ClientTranscript[7] = sc.ClientTranscript[7], sc.ClientTranscript[6]
			},
			want: "must send SubscribeInit, receive SubscribeResult, and then send PullCredit",
		},
		{
			name: "non_retry_missing_expected_error",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.SdkExpectations.Outcome.ExpectedError = nil
			},
			want: "requires sdk_expectations.outcome.expected_error",
		},
		{
			name: "non_retry_has_subsequent_attempt",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ClientTranscript = append(sc.ClientTranscript[:1], proto.Clone(sc.ClientTranscript[0]).(*contractv1.TranscriptEvent))
				sc.ClientTranscript[1].StepId = "sneaky_retry"
			},
			want: "expected_retry = false but client_transcript issued subsequent attempt",
		},
		{
			name: "without_idempotency_key_sets_key",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_commit_result_unknown_without_key_no_retry")
				sc.ClientTranscript[0].GetUnaryCall().IdempotencyKeySlot = "k_bad"
			},
			want: "WITHOUT_IDEMPOTENCY_KEY request must not set idempotency_key",
		},
		{
			name: "unknown_reason_claim_rejected",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_Reason{Reason: "NO_SUCH_REASON"}
			},
			want: `reason "NO_SUCH_REASON" is not defined in defs/reasons.txtpb`,
		},
		{
			name: "other_fallback_with_code_in_code_fallbacks_rejected",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "other_fallback_data_loss_omit_no_retry")
				sc.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_OtherFallback{OtherFallback: 14}
			},
			want: "is listed in code_fallbacks; use code_fallback instead",
		},
		{
			name: "code_fallback_on_real_in_memory_rejected",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_with_key_retry")
				sc.ServerScript.Backend = &contractv1.ServerScript_RealInMemory{RealInMemory: &contractv1.RealServerSetup{}}
			},
			want: "fallback claims require server_script.surrogate backed by RpcErrorSpec",
		},
		{
			name: "query_after_first_row_surrogate_row_count_mismatch",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_query_after_first_row_no_retry")
				q := sc.ServerScript.GetSurrogate().Interactions[0].GetServerStream().Frames[0].GetQuery()
				q.Rows = append(q.Rows, proto.Clone(q.Rows[0]).(*osmiav1.Row))
			},
			want: "surrogate emitted",
		},
		{
			name: "non_retry_surrogate_without_quiescent_or_last_strict",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ServerScript.GetSurrogate().MatchMode = contractv1.SurrogateMatchMode_SURROGATE_MATCH_MODE_BY_PROCEDURE_FIFO
				sc.ClientTranscript = sc.ClientTranscript[:1]
			},
			want: "must assert_quiescent for RPC_PROCEDURE_EXECUTE_TX or end a STRICT_ORDER script",
		},
		// Finding 1: authoritative policy table checks.
		{
			name: "contradict_never_row_retry_true",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, src := findScenario(t, suites, "row_tx_conflict_with_key_retry")
				c := proto.Clone(src).(*contractv1.Scenario)
				c.Id = "bad_never_retry_true"
				for _, e := range []*contractv1.RpcErrorSpec{
					c.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError(),
					c.ClientTranscript[0].GetUnaryCall().Expect.GetRpcError(),
				} {
					e.Code, e.Reason = code.Code_ALREADY_EXISTS, "UNIQUE_VIOLATION"
				}
				c.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_Reason{Reason: "UNIQUE_VIOLATION"}
				suites[0].suite.Scenarios = append(suites[0].suite.Scenarios, c)
			},
			want: "contradicts policy RETRY_NEVER (want expected_retry=false)",
		},
		{
			name: "contradict_unavailable_fallback_control_retry_true",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, src := findScenario(t, suites, "fallback_aborted_unknown_control_retry")
				c := proto.Clone(src).(*contractv1.Scenario)
				c.Id = "bad_unavail_ctrl_retry_true"
				for _, e := range []*contractv1.RpcErrorSpec{
					c.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError(),
					c.ClientTranscript[0].GetUnaryCall().Expect.GetRpcError(),
				} {
					e.Code = code.Code_UNAVAILABLE
				}
				c.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_CodeFallback{CodeFallback: code.Code_UNAVAILABLE}
				suites[0].suite.Scenarios = append(suites[0].suite.Scenarios, c)
			},
			want: "contradicts policy RETRY_SAFE_OR_IDEMPOTENT (want expected_retry=false)",
		},
		{
			name: "inapplicable_condition_for_policy",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, src := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				c := proto.Clone(src).(*contractv1.Scenario)
				c.Id = "bad_inapplicable"
				c.ErrorClaims[0].Condition = contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC
				suites[0].suite.Scenarios = append(suites[0].suite.Scenarios, c)
			},
			want: "condition is not applicable for policy RETRY_NEVER",
		},
		{
			name: "inapplicable_tx_conflict_watch_reconnect",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, src := findScenario(t, suites, "row_tx_conflict_with_key_retry")
				c := proto.Clone(src).(*contractv1.Scenario)
				c.Id = "bad_tx_conflict_watch"
				c.ErrorClaims[0].Condition = contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT
				suites[0].suite.Scenarios = append(suites[0].suite.Scenarios, c)
			},
			want: "condition is not applicable for policy RETRY_ALWAYS",
		},
		{
			name: "inapplicable_aborted_fallback_watch_reconnect",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, src := findScenario(t, suites, "fallback_aborted_omit_with_key_retry")
				c := proto.Clone(src).(*contractv1.Scenario)
				c.Id = "bad_aborted_watch"
				c.ErrorClaims[0].Condition = contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT
				suites[0].suite.Scenarios = append(suites[0].suite.Scenarios, c)
			},
			want: "condition is not applicable for policy RETRY_ALWAYS",
		},
		// Finding 2: complete retry proof verification.
		{
			name: "second_attempt_without_surrogate_interaction",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_control_retry")
				s := sc.ServerScript.GetSurrogate()
				s.Interactions = s.Interactions[:1]
			},
			want: "retry attempt has no matching surrogate interaction",
		},
		{
			name: "second_attempt_different_statement",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_control_retry")
				sc.ServerScript.GetSurrogate().Interactions[1].GetUnary().Request.GetControl().Sql = "RESUME CONSUMER public.other"
				sc.ClientTranscript[1].GetUnaryCall().Request.GetControl().Sql = "RESUME CONSUMER public.other"
			},
			want: "retry attempt request in client_transcript does not match initial attempt",
		},
		{
			name: "second_attempt_surrogate_different_statement",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_control_retry")
				sc.ServerScript.GetSurrogate().Interactions[1].GetUnary().Request.GetControl().Sql = "RESUME CONSUMER public.other"
			},
			want: "retry attempt request in surrogate script does not match initial attempt",
		},
		{
			name: "second_attempt_other_client",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_control_retry")
				sc.ClientTranscript[1].ClientId = "client_2"
			},
			want: `retry attempt uses client_id "client_2", want "client_1"`,
		},
		{
			name: "retry_claim_nil_sdk_expectations",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_tx_conflict_control_retry")
				sc.SdkExpectations = nil
			},
			want: "expected_retry = true requires sdk_expectations",
		},
		{
			name: "token_sequence_unrelated_to_wire",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unauthenticated_with_callback_retry")
				sc.SdkExpectations.ClientOptions.TokenSequence = []string{"foo", "bar"}
			},
			want: "client_transcript authorization headers must match sdk_expectations.client_options.token_sequence in order",
		},
		{
			name: "surrogate_auth_swapped",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unauthenticated_with_callback_retry")
				ints := sc.ServerScript.GetSurrogate().Interactions
				ints[0].Headers.ExactAuthorization, ints[1].Headers.ExactAuthorization = ints[1].Headers.ExactAuthorization, ints[0].Headers.ExactAuthorization
			},
			want: "surrogate exact_authorization headers must match sdk_expectations.client_options.token_sequence in order",
		},
		{
			name: "surrogate_auth_duplicate",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unauthenticated_with_callback_retry")
				ints := sc.ServerScript.GetSurrogate().Interactions
				ints[1].Headers.ExactAuthorization = ints[0].Headers.ExactAuthorization
			},
			want: "surrogate retry must enforce distinct exact_authorization headers",
		},
		// Finding 3: named-reason domain must be osmiadb.
		{
			name: "row_claim_foreign_domain",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError().Domain = "evil"
				sc.ClientTranscript[0].GetUnaryCall().Expect.GetRpcError().Domain = "evil"
				sc.SdkExpectations.Outcome.ExpectedError.Domain = "evil"
			},
			want: "claimed error does not appear in client_transcript",
		},
		// Finding 4: per-claimTarget unlisted-shape enforcement.
		{
			name: "aborted_and_unavailable_fallback_only_omit_shape",
			mutate: func(t *testing.T, suites []loadedSuite) {
				for _, ls := range suites {
					for _, sc := range ls.suite.GetScenarios() {
						if !strings.HasPrefix(sc.Id, "fallback_aborted_") && !strings.HasPrefix(sc.Id, "fallback_unavailable_") {
							continue
						}
						var es []*contractv1.RpcErrorSpec
						for _, it := range sc.ServerScript.GetSurrogate().Interactions {
							es = append(es, it.GetUnary().GetOutcome().GetRpcError(), it.GetServerStream().GetTerminal().GetRpcError())
							for _, st := range it.GetBidiStream().GetSteps() {
								es = append(es, st.GetTerminate().GetRpcError())
							}
						}
						for _, ev := range sc.ClientTranscript {
							es = append(es, ev.GetUnaryCall().GetExpect().GetRpcError(), ev.GetServerStreamCall().GetExpectTerminal().GetRpcError(), ev.GetRecvBidi().GetExpect().GetRpcError())
						}
						es = append(es, sc.SdkExpectations.Outcome.GetExpectedError())
						for _, e := range es {
							if e != nil {
								e.Reason, e.Domain, e.Metadata, e.OmitErrorInfo = "", "", nil, true
							}
						}
					}
				}
			},
			want: "missing fallback coverage for code_fallback aborted with unlisted error shape unknown_reason",
		},
		{
			name: "other_fallback_only_omit_shape",
			mutate: func(t *testing.T, suites []loadedSuite) {
				for _, id := range []string{"other_fallback_data_loss_unknown_reason_no_retry", "other_fallback_permission_denied_mismatch_no_retry"} {
					for i, s := range removeScenario(suites, id) {
						suites[i] = s
					}
				}
			},
			want: "missing fallback coverage for other_code_fallback with unlisted error shape unknown_reason",
		},
		// Finding 5: READ_ONLY_OR_DRY_RUN must not carry an idempotency_key.
		{
			name: "read_only_or_dry_run_with_idempotency_key",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_execute_tx_dry_run_retry")
				sc.ClientTranscript[0].GetUnaryCall().IdempotencyKeySlot = "k_bad"
			},
			want: "READ_ONLY_OR_DRY_RUN request must not set idempotency_key",
		},
		{
			name: "read_only_or_dry_run_surrogate_missing_must_be_empty",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_execute_tx_dry_run_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Request.IdempotencyKey = nil
			},
			want: "surrogate interaction for READ_ONLY_OR_DRY_RUN must set idempotency_key.must_be_empty = true",
		},
		{
			name: "read_only_or_dry_run_retry_with_idempotency_key",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_execute_tx_dry_run_retry")
				sc.ClientTranscript[1].GetUnaryCall().IdempotencyKeySlot = "k_bad"
			},
			want: "READ_ONLY_OR_DRY_RUN retry attempt must not set idempotency_key",
		},
		{
			name: "read_only_or_dry_run_retry_surrogate_missing_must_be_empty",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_execute_tx_dry_run_retry")
				sc.ServerScript.GetSurrogate().Interactions[1].GetUnary().Request.IdempotencyKey = nil
			},
			want: "READ_ONLY_OR_DRY_RUN surrogate retry must set idempotency_key.must_be_empty = true",
		},
		{
			name: "fallback_empty_reason_omit_false",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_aborted_unknown_control_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError().Reason = ""
			},
			want: "error with omit_error_info = false must carry a non-empty reason",
		},
		{
			name: "fallback_listed_pair_rejected",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_aborted_unknown_control_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError().Reason = "TX_CONFLICT"
				sc.ClientTranscript[0].GetUnaryCall().Expect.GetRpcError().Reason = "TX_CONFLICT"
			},
			want: `(aborted, "TX_CONFLICT") matches a listed error row, not a fallback`,
		},
		{
			name: "code_only_row_not_listed",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_CodeOnlyRow{CodeOnlyRow: code.Code_ABORTED}
			},
			want: "code_only_row aborted is not a code-only row in defs/reasons.txtpb",
		},
		{
			name: "code_fallback_not_in_code_fallbacks",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_aborted_omit_with_key_retry")
				sc.ErrorClaims[0].Target = &contractv1.ErrorCoverageClaim_CodeFallback{CodeFallback: code.Code_DATA_LOSS}
			},
			want: "code_fallback data_loss is not listed in code_fallbacks",
		},
		{
			name: "fallback_surrogate_code_mismatch",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_aborted_omit_with_key_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError().Code = code.Code_INTERNAL
			},
			want: "surrogate RpcErrorSpec code internal does not match claim code aborted",
		},
		{
			name: "fallback_transcript_surrogate_mismatch",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_aborted_unknown_control_retry")
				sc.ClientTranscript[0].GetUnaryCall().Expect.GetRpcError().Reason = "OTHER_UNLISTED_REASON"
			},
			want: "client_transcript rpc_error",
		},
		{
			name: "fallback_no_retry_proof_enforced",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "fallback_unavailable_omit_control_no_retry")
				sc.SdkExpectations.Outcome.ExpectedError.Code = code.Code_ABORTED
			},
			want: "does not match injected error",
		},
		{
			name: "non_fallback_surrogate_error_mismatch",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				sc.ServerScript.GetSurrogate().Interactions[0].GetUnary().Outcome.GetRpcError().Reason = "TX_CONFLICT"
			},
			want: `surrogate RpcErrorSpec (already_exists, "TX_CONFLICT", domain="osmiadb", omit=false) does not match claim`,
		},
		{
			name: "strict_order_stops_at_non_optional",
			mutate: func(t *testing.T, suites []loadedSuite) {
				_, sc := findScenario(t, suites, "row_unique_violation_with_key_no_retry")
				s := sc.ServerScript.GetSurrogate()
				blocker := &contractv1.SurrogateInteraction{
					InteractionId: "blocker",
					Procedure:     contractv1.RpcProcedure_RPC_PROCEDURE_GET_SERVER_INFO,
					Exchange: &contractv1.SurrogateInteraction_Unary{
						Unary: &contractv1.UnaryExchange{
							Outcome: &contractv1.SurrogateTerminal{
								Result: &contractv1.SurrogateTerminal_OkUnary{
									OkUnary: &contractv1.SurrogateResponseMessage{
										Message: &contractv1.SurrogateResponseMessage_GetServerInfo{GetServerInfo: &osmiav1.GetServerInfoResponse{}},
									},
								},
							},
						},
					},
				}
				s.Interactions = append([]*contractv1.SurrogateInteraction{blocker}, s.Interactions...)
			},
			want: "client_transcript error attempt has no matching surrogate interaction",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mutated := cloneLoadedSuites(base)
			tc.mutate(t, mutated)
			assertHasProblem(t, checkCoverage(mutated), tc.want)
		})
	}
}

func TestVerifyGuardsDirect(t *testing.T) {
	t.Parallel()

	baseAttempt := func(proc contractv1.RpcProcedure) *observedAttempt {
		return &observedAttempt{
			proc:           proc,
			clientID:       "c1",
			startPos:       0,
			endPos:         0,
			errorPos:       0,
			key:            noAttemptKey{},
			req:            noRequest{},
			outcome:        outcomeUnset{},
			quiescentProcs: map[contractv1.RpcProcedure]bool{},
		}
	}
	surrView := func(k keyExpect) surrogateView {
		return surrogateView{
			req:      noRequest{},
			terminal: surrNoTerminal{},
			key:      k,
		}
	}
	assertContains := func(name, got, want string) {
		t.Helper()
		if !strings.Contains(got, want) {
			t.Errorf("%s: got %q, want substring %q", name, got, want)
		}
	}

	t.Run("verifyAttemptMatchesCondition", func(t *testing.T) {
		t.Parallel()
		scNoTok := &contractv1.Scenario{SdkExpectations: &contractv1.SdkExpectations{}}
		scTwoTok := &contractv1.Scenario{SdkExpectations: &contractv1.SdkExpectations{
			ClientOptions: &contractv1.SdkClientOptions{TokenSequence: []string{"t1", "t2"}},
		}}

		aCtrl := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL)
		assertContains("with_key_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, scNoTok), "does not accept idempotency_key")

		aTxNoKey := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		assertContains("with_key_missing", verifyAttemptMatchesCondition(aTxNoKey, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, scNoTok), "missing idempotency_key")

		aTxSurrNoKey := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		aTxSurrNoKey.key = slotAttemptKey{slot: "k1"}
		aTxSurrNoKey.surrogate = opt.Some(surrView(keyUnset{}))
		assertContains("with_key_surr_unset", verifyAttemptMatchesCondition(aTxSurrNoKey, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, scNoTok), "surrogate interaction does not expect an idempotency_key")

		assertContains("without_key_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY, scNoTok), "not an idempotency-key RPC")

		aTxSurrNotEmpty := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		aTxSurrNotEmpty.surrogate = opt.Some(surrView(keyUnset{}))
		assertContains("without_key_surr_not_empty", verifyAttemptMatchesCondition(aTxSurrNotEmpty, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY, scNoTok), "must set idempotency_key.must_be_empty = true")

		assertContains("control_wrong_proc", verifyAttemptMatchesCondition(aTxNoKey, contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC, scNoTok), "not RPC_PROCEDURE_CONTROL")
		assertContains("control_job_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_CONTROL_JOB_RPC, scNoTok), "not RPC_PROCEDURE_CONTROL_JOB")
		assertContains("ro_dry_not_ro", verifyAttemptMatchesCondition(aTxNoKey, contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN, scNoTok), "must be GetServerInfo, read_only, or dry_run")

		aROBadSurr := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		aROBadSurr.readOnly = true
		aROBadSurr.surrogate = opt.Some(surrView(keyMustBeEmpty{}))
		assertContains("ro_dry_surr_mismatch", verifyAttemptMatchesCondition(aROBadSurr, contractv1.RetryCondition_RETRY_CONDITION_READ_ONLY_OR_DRY_RUN, scNoTok), "must enforce read_only or dry_run")

		assertContains("extend_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC, scNoTok), "not RPC_PROCEDURE_EXTEND")
		assertContains("watch_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT, scNoTok), "not RPC_PROCEDURE_WATCH")
		assertContains("consume_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT, scNoTok), "not RPC_PROCEDURE_CONSUME")
		assertContains("q_before_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW, scNoTok), "not RPC_PROCEDURE_QUERY")

		aQBeforeSurrFrame := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_QUERY)
		sq := surrView(keyUnset{})
		sq.queryTotal = 1
		aQBeforeSurrFrame.surrogate = opt.Some(sq)
		assertContains("q_before_surr_frame", verifyAttemptMatchesCondition(aQBeforeSurrFrame, contractv1.RetryCondition_RETRY_CONDITION_QUERY_BEFORE_FIRST_ROW, scNoTok), "zero frames before error in surrogate script")

		assertContains("q_after_wrong_proc", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_QUERY_AFTER_FIRST_ROW, scNoTok), "not RPC_PROCEDURE_QUERY")
		assertContains("tok_cb_short_seq", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK, scNoTok), "at least 2 tokens")
		assertContains("tok_cb_no_auth", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WITH_TOKEN_CALLBACK, scTwoTok), "requires an authorization header")
		assertContains("without_tok_cb_multi", verifyAttemptMatchesCondition(aCtrl, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_TOKEN_CALLBACK, scTwoTok), "must not configure a multi-token refresh sequence")
	})

	t.Run("verifyRetryProof", func(t *testing.T) {
		t.Parallel()
		sc := &contractv1.Scenario{SdkExpectations: &contractv1.SdkExpectations{}}
		pair := func(proc contractv1.RpcProcedure) (*observedAttempt, *observedAttempt) {
			a1 := baseAttempt(proc)
			a2 := baseAttempt(proc)
			a2.startPos = 1
			return a1, a2
		}

		// verifyAttemptMatchesCondition error propagated.
		a1, a2 := pair(contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL)
		assertContains("cond_fail", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_EXTEND_RPC, sc), "not RPC_PROCEDURE_EXTEND")

		// startPos <= errorPos.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL)
		a2.startPos = 0
		assertContains("start_before_err", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC, sc), "must start after")

		// Different procedure.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL)
		a2.proc = contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL_JOB
		assertContains("diff_proc", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_CONTROL_RPC, sc), "uses procedure")

		// WITH_IDEMPOTENCY_KEY guards.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		a1.key = slotAttemptKey{slot: "k1"}
		assertContains("key_a2_missing", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, sc), "retry attempt is missing idempotency_key")

		a2.key = slotAttemptKey{slot: "k1"}
		s1Eq := surrView(keyEqualsSlot{slot: "k1"})
		s2Bad := surrView(keyDiffersSlot{slot: "k1"})
		a2.surrogate = opt.Some(s2Bad)
		assertContains("key_eq_slot_bad", verifyRetryProof(a1, opt.Some(s1Eq), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, sc), "must check equals_slot")

		s1Exact := surrView(keyExact{value: "abc"})
		s2Exact := surrView(keyExact{value: "xyz"})
		a2.surrogate = opt.Some(s2Exact)
		assertContains("key_exact_bad", verifyRetryProof(a1, opt.Some(s1Exact), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, sc), "same exact_key")

		a1.surrogate = opt.Some(surrView(keyUnset{}))
		// Bypass verifyAttemptMatchesCondition by giving a1 a valid key on transcript and unset on s1Opt only.
		a1Unset := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		a1Unset.key = exactAttemptKey{value: "abc"}
		a2Unset := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		a2Unset.startPos = 1
		a2Unset.key = exactAttemptKey{value: "abc"}
		a2Unset.surrogate = opt.Some(surrView(keyUnset{}))
		assertContains("key_s1_unset", verifyRetryProof(a1Unset, opt.Some(surrView(keyUnset{})), []*observedAttempt{a1Unset, a2Unset}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITH_IDEMPOTENCY_KEY, sc), "initial attempt must capture or pin")

		// WATCH_RECONNECT guards.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_WATCH)
		assertContains("watch_no_wm", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT, sc), "non-heartbeat watermark")

		a1.watchWatermarks = []string{"w1"}
		s1BadWM := surrView(keyUnset{})
		s1BadWM.watchWMs = []string{"w-other"}
		a2.surrogate = opt.Some(surrView(keyUnset{}))
		assertContains("watch_s1_wm_mismatch", verifyRetryProof(a1, opt.Some(s1BadWM), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT, sc), "watermark does not match client_transcript")

		a2.afterWatermark = opt.Some("w1")
		s1GoodWM := surrView(keyUnset{})
		s1GoodWM.watchWMs = []string{"w1"}
		assertContains("watch_s2_missing_wm", verifyRetryProof(a1, opt.Some(s1GoodWM), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WATCH_RECONNECT, sc), "surrogate retry attempt must enforce after_watermark")

		// CONSUME_RECONNECT surrogate guard.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_CONSUME)
		a2.consumeOrder.recordInit()
		a2.consumeOrder.recordSubscribed()
		a2.consumeOrder.recordCredit(1)
		a2.surrogate = opt.Some(surrView(keyUnset{}))
		assertContains("consume_s2_bad", verifyRetryProof(a1, opt.Some(surrView(keyUnset{})), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_CONSUME_RECONNECT, sc), "surrogate retry must enforce SubscribeInit")

		// Incompatible condition.
		a1, a2 = pair(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		assertContains("incompat_cond", verifyRetryProof(a1, opt.None[surrogateView](), []*observedAttempt{a1, a2}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY, sc), "incompatible with expected_retry = true")
	})

	t.Run("checkPolicyCoverage_unspecified", func(t *testing.T) {
		t.Parallel()
		var problems []problem
		checkPolicyCoverage(
			relPath("spec/sdk-contract"),
			loadReasonsUniverse(),
			reasonTarget{reason: "TX_CONFLICT", code: connect.CodeAborted},
			osmiadefsv1.Retry_RETRY_UNSPECIFIED,
			allRetryConditions(),
			newCoverageState(),
			func(f relPath, format string, args ...any) {
				problems = append(problems, problem{file: f, msg: fmt.Sprintf(format, args...)})
			},
		)
		assertHasProblem(t, problems, "has RETRY_UNSPECIFIED policy")
	})

	t.Run("verifyNoRetryProof", func(t *testing.T) {
		t.Parallel()
		errID := infoError{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", domain: defaultErrorDomain}
		sc := &contractv1.Scenario{
			SdkExpectations: &contractv1.SdkExpectations{
				Outcome: &contractv1.SdkOutcomeAssertion{
					ExpectedError: &contractv1.RpcErrorSpec{
						Code:   code.Code_ALREADY_EXISTS,
						Reason: "TX_CONFLICT",
					},
					ExpectMetadataPreserved: true,
				},
			},
		}
		aCtrl := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_CONTROL)
		assertContains("cond_fail", verifyNoRetryProof(aCtrl, []*observedAttempt{aCtrl}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY, sc, errID), "not an idempotency-key RPC")

		aTx := baseAttempt(contractv1.RpcProcedure_RPC_PROCEDURE_EXECUTE_TX)
		assertContains("expected_err_mismatch", verifyNoRetryProof(aTx, []*observedAttempt{aTx}, 0, contractv1.RetryCondition_RETRY_CONDITION_WITHOUT_IDEMPOTENCY_KEY, sc, errID), "does not match injected error")
	})
}

func TestCheckDirRejectsDroppedRowOnDisk(t *testing.T) {
	t.Parallel()
	srcRoot := filepath.Join("..", "..", "spec", "sdk-contract")
	dstRoot := t.TempDir()
	entries, err := os.ReadDir(srcRoot)
	if err != nil {
		t.Fatalf("readdir %s: %v", srcRoot, err)
	}
	for _, ent := range entries {
		if ent.IsDir() {
			subEntries, err := os.ReadDir(filepath.Join(srcRoot, ent.Name()))
			if err != nil {
				t.Fatalf("readdir sub %s: %v", ent.Name(), err)
			}
			for _, sub := range subEntries {
				data, err := os.ReadFile(filepath.Join(srcRoot, ent.Name(), sub.Name()))
				if err != nil {
					t.Fatalf("read %s: %v", sub.Name(), err)
				}
				if sub.Name() == "retry_matrix.json" {
					// Corrupt the file by replacing scenarios array with empty array.
					data = []byte(`{"schema_version":1,"suite_id":"retry_matrix","description":"empty","scenarios":[]}`)
				}
				writeFile(t, dstRoot, filepath.ToSlash(filepath.Join(ent.Name(), sub.Name())), string(data))
			}
			continue
		}
		data, err := os.ReadFile(filepath.Join(srcRoot, ent.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", ent.Name(), err)
		}
		writeFile(t, dstRoot, ent.Name(), string(data))
	}
	problems, err := checkDir(dstRoot)
	if err != nil {
		t.Fatalf("checkDir: %v", err)
	}
	assertHasProblem(t, problems, `missing error coverage for reason "TX_CONFLICT"`)
}
