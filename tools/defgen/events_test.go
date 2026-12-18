package main

import "testing"

func TestParamName(t *testing.T) {
	tests := []struct{ field, want string }{
		{"node_id", "nodeID"},
		{"disk_free_bytes", "diskFreeBytes"},
		{"type", "type_"},   // a keyword
		{"error", "error_"}, // a predeclared identifier
		{"string", "string_"},
		{"r", "r_"},                    // a name that the body of the function uses
		{"dberr", "dberr_"},            // the package of the types of the parameters
		{"msg_strings", "msgStrings_"}, // a function of the generated package
	}
	for _, tt := range tests {
		if got := paramName(tt.field); got != tt.want {
			t.Errorf("paramName(%q) = %q, want %q", tt.field, got, tt.want)
		}
	}
}
