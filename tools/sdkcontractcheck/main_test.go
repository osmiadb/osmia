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
          "bearer_token_slot": "admin_token",
          "capture_catalog_version_slot": "cv1",
          "unary_call": {
            "procedure": "RPC_PROCEDURE_EXECUTE_CATALOG_TX",
            "idempotency_key_slot": "k1",
            "request": {
              "execute_catalog_tx": {
                "statements": [{ "sql": "CREATE TABLE public.t (id INT64 PRIMARY KEY)" }]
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
	writeFile(t, dir, "companions/schema.sql", "CREATE TABLE public.t (id INT64 PRIMARY KEY);\n")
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
		writeFile(t, dir, "c/unspec.sql", "CREATE TABLE public.t (id INT64 PRIMARY KEY);")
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
		assertHasProblem(t, problems, `headers.matches_slot "missing_cv"`)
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
          "bearer_token_slot": "admin_token",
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
		assertHasProblem(t, problems, `slot "rid" has kind rule_id`)
		assertHasProblem(t, problems, `gate "g_missing" is used before await_handler_gate`)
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
