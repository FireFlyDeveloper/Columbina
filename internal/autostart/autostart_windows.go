//go:build windows

package autostart

import (
	"errors"
	"fmt"

	"golang.org/x/sys/windows/registry"
)

const (
	winRunKeyPath = `Software\Microsoft\Windows\CurrentVersion\Run`
	winValueName  = "Columbina"
)

func checkOS(_ string) (Status, error) {
	st := Status{
		Method:    "windows_registry",
		Path:      `HKCU\` + winRunKeyPath + `\` + winValueName,
		Supported: true,
	}
	k, err := registry.OpenKey(registry.CURRENT_USER, winRunKeyPath, registry.QUERY_VALUE)
	if err != nil {
		if errors.Is(err, registry.ErrNotExist) {
			st.Details = "Run-on-boot registry key not present yet"
			return st, nil
		}
		return st, err
	}
	defer k.Close()
	val, _, err := k.GetStringValue(winValueName)
	if err != nil {
		if errors.Is(err, registry.ErrNotExist) {
			st.Details = "Not enabled at user login"
			return st, nil
		}
		return st, err
	}
	st.Enabled = true
	st.Command = val
	st.Details = "Starts automatically in your interactive desktop session on login (no admin required)"
	return st, nil
}

func enableOS(execPath, _ string) (Status, error) {
	k, _, err := registry.CreateKey(registry.CURRENT_USER, winRunKeyPath, registry.SET_VALUE)
	if err != nil {
		return Status{Method: "windows_registry", Supported: true}, err
	}
	defer k.Close()
	cmd := fmt.Sprintf("\"%s\" app --minimized", execPath)
	if err := k.SetStringValue(winValueName, cmd); err != nil {
		return Status{Method: "windows_registry", Supported: true}, err
	}
	return Status{
		Enabled:   true,
		Method:    "windows_registry",
		Path:      `HKCU\` + winRunKeyPath + `\` + winValueName,
		Command:   cmd,
		Supported: true,
		Details:   "Starts automatically in your interactive desktop session on login (no admin required)",
	}, nil
}

func disableOS(_ string) (Status, error) {
	k, err := registry.OpenKey(registry.CURRENT_USER, winRunKeyPath, registry.SET_VALUE)
	if err != nil {
		if errors.Is(err, registry.ErrNotExist) {
			return checkOS("")
		}
		return Status{Method: "windows_registry", Supported: true}, err
	}
	defer k.Close()
	if err := k.DeleteValue(winValueName); err != nil && !errors.Is(err, registry.ErrNotExist) {
		return Status{Method: "windows_registry", Supported: true}, err
	}
	return checkOS("")
}
