package server

import (
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func TestRPCNameCoversAllServiceProcedures(t *testing.T) {
	files := []protoreflect.FileDescriptor{
		osmiav1.File_osmia_v1_database_service_proto,
		osmiav1.File_osmia_v1_test_service_proto,
	}
	checked := 0
	for _, fd := range files {
		svcs := fd.Services()
		for i := range svcs.Len() {
			svc := svcs.Get(i)
			methods := svc.Methods()
			for j := range methods.Len() {
				m := methods.Get(j)
				proc := "/" + string(svc.FullName()) + "/" + string(m.Name())
				got := rpcName(proc).String()
				if got != string(m.Name()) {
					t.Errorf("rpcName(%q) = %q, want %q", proc, got, m.Name())
				}
				checked++
			}
		}
	}
	if checked == 0 {
		t.Fatal("checked 0 RPC procedures")
	}
}
