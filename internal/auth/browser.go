package auth

import (
	"context"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"
)

type SystemBrowser struct{}

func (SystemBrowser) OpenURL(ctx context.Context, target string) error {
	command := exec.CommandContext(ctx, "xdg-open", target)
	if os.Getenv("GDL_APPIMAGE_ENV") == "1" {
		command.Env = browserHostEnvironment()
	}
	command.Stdout = io.Discard
	command.Stderr = io.Discard
	if err := command.Start(); err != nil {
		return err
	}
	// Some xdg-open backends stay running as long as the browser is open.
	// Wait briefly for immediate launch errors without blocking sign-in.
	result := make(chan error, 1)
	go func() { result <- command.Wait() }()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case err := <-result:
		return err
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func browserHostEnvironment() []string {
	keys := []string{"PATH", "LD_LIBRARY_PATH", "QT_PLUGIN_PATH", "QT_QPA_PLATFORM_PLUGIN_PATH"}
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return key == "GDL_APPIMAGE_ENV" || strings.HasPrefix(key, "GDL_HOST_") || slices.Contains(keys, key)
	})
	for _, key := range keys {
		if value := os.Getenv("GDL_HOST_" + key); value != "" {
			env = append(env, key+"="+value)
		}
	}
	return env
}
