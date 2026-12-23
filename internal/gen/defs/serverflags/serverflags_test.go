package serverflags

import (
	"testing"
	"time"
)

func TestDefaults(t *testing.T) {
	if v, ok := DataDir.Default(); !ok || v != "./osmia-data" || DataDir.Kind() != KindPath {
		t.Errorf("--data-dir has the default %q, %v and the kind %v", v, ok, DataDir.Kind())
	}
	if v, ok := InMemory.DefaultBool(); !ok || v {
		t.Errorf("--in-memory has the bool default %v, %v", v, ok)
	}
	if v, ok := Auth.DefaultDuration(); ok {
		t.Errorf("--auth, a bool, has the interval default %v", v)
	}
	if v, ok := BackupRetention.DefaultDuration(); !ok || v != 14*24*time.Hour {
		t.Errorf("--backup-retention has the interval default %v, %v", v, ok)
	}
	if _, ok := Config.Default(); ok {
		t.Error("--config has a default value")
	}
	if _, ok := Config.DefaultBool(); ok {
		t.Error("--config, a path, has a bool default")
	}
}

func TestSameAs(t *testing.T) {
	other, ok := RaftAdvertise.SameAs()
	if !ok || other.Name() != "--raft-listen" {
		t.Errorf("--raft-advertise has its default from %q, %v", other.Name(), ok)
	}
	if _, ok := RaftAdvertise.Default(); ok {
		t.Error("--raft-advertise has a default value of its own")
	}
	if _, ok := Listen.SameAs(); ok {
		t.Error("--listen has its default from another flag")
	}
}

func TestAll(t *testing.T) {
	all := All()
	if len(all) != 18 || all[0].Name() != "--config" || all[17].Name() != "--quiesce" {
		t.Errorf("All gives %d flags", len(all))
	}
	if KindLogLevel.String() != "log level" || Kind(0).String() != "" {
		t.Errorf("the names of the kinds are %q and %q", KindLogLevel.String(), Kind(0).String())
	}
}

func TestZeroItem(t *testing.T) {
	var i Item
	if i.Name() != "" || i.Kind() != 0 {
		t.Errorf("the zero Item has the name %q and the kind %v", i.Name(), i.Kind())
	}
	if _, ok := i.Default(); ok {
		t.Error("the zero Item has a default value")
	}
}
