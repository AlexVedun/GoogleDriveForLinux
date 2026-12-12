package auth

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestSystemBrowserUsesHostEnvironmentAndReportsLaunchFailure(t *testing.T) {
	dir := t.TempDir()
	opener := filepath.Join(dir, "xdg-open")
	t.Setenv("PATH", dir)
	t.Setenv("GDL_APPIMAGE_ENV", "1")
	t.Setenv("GDL_HOST_PATH", "/usr/bin")
	t.Setenv("GDL_HOST_LD_LIBRARY_PATH", "/host/lib")
	t.Setenv("GDL_HOST_QT_PLUGIN_PATH", "")
	t.Setenv("LD_LIBRARY_PATH", "/appimage/lib")
	t.Setenv("QT_PLUGIN_PATH", "/appimage/plugins")
	t.Setenv("QT_QPA_PLATFORM_PLUGIN_PATH", "/appimage/platforms")
	check := `#!/bin/sh
[ "$PATH" = /usr/bin ] &&
[ "$LD_LIBRARY_PATH" = /host/lib ] &&
[ -z "${QT_PLUGIN_PATH+x}" ] &&
[ -z "${QT_QPA_PLATFORM_PLUGIN_PATH+x}" ] &&
[ -z "${GDL_APPIMAGE_ENV+x}" ] &&
[ "$1" = https://example.test/login ]
`
	if err := os.WriteFile(opener, []byte(check), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := (SystemBrowser{}).OpenURL(context.Background(), "https://example.test/login"); err != nil {
		t.Fatalf("opening with host environment: %v", err)
	}
	if err := os.WriteFile(opener, []byte("#!/bin/sh\nexit 3\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := (SystemBrowser{}).OpenURL(context.Background(), "https://example.test/login"); err == nil {
		t.Fatal("browser launcher failure was ignored")
	}
}
