//go:build linux

package autostart

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestXDGAutostartEnableCheckDisable(t *testing.T) {
	tmp := t.TempDir()
	cfgHome := filepath.Join(tmp, "config")
	dataHome := filepath.Join(tmp, "data")
	t.Setenv("XDG_CONFIG_HOME", cfgHome)
	t.Setenv("XDG_DATA_HOME", dataHome)

	st, err := Check("xdg")
	if err != nil {
		t.Fatalf("Check initial: %v", err)
	}
	if st.Enabled || !st.Supported {
		t.Fatalf("expected disabled & supported, got %+v", st)
	}

	execPath := "/usr/local/bin/columbina"
	st, err = Enable(execPath, "xdg")
	if err != nil {
		t.Fatalf("Enable: %v", err)
	}
	if !st.Enabled || st.Method != "xdg" {
		t.Fatalf("expected enabled xdg, got %+v", st)
	}
	data, err := os.ReadFile(filepath.Join(cfgHome, "autostart", "columbina.desktop"))
	if err != nil {
		t.Fatalf("read autostart desktop: %v", err)
	}
	if !strings.Contains(string(data), "app --minimized") {
		t.Fatalf("expected app --minimized in desktop entry: %s", string(data))
	}

	st, err = Check("xdg")
	if err != nil || !st.Enabled {
		t.Fatalf("Check after Enable: st=%+v err=%v", st, err)
	}

	st, err = Disable("xdg")
	if err != nil || st.Enabled {
		t.Fatalf("Disable failed: st=%+v err=%v", st, err)
	}
	if _, err := os.Stat(filepath.Join(cfgHome, "autostart", "columbina.desktop")); !os.IsNotExist(err) {
		t.Fatalf("expected desktop entry removed, err=%v", err)
	}
}
