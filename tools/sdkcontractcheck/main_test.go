package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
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

	problems, err := checkDir(dir)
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
		problems, err := checkDir(dir)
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
		problems, err := checkDir(dir)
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
		problems, err := checkDir(dir)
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
		problems, err := checkDir(dir)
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
		problems, err := checkDir(dir)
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
		problems, err := checkDir(dir)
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
		problems, err := checkDir(dir)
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

	problems, err := checkDir(dir)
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
		problems, err := checkDir(dir)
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
		problems, err := checkDir(dir)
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
		problems, err := checkDir(dir)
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
	problems, err := checkDir(dir)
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
			problems, err := checkDir(dir)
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
