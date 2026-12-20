//go:build !linux && !windows

package autostart

func checkOS(_ string) (Status, error) {
	return Status{Method: "unsupported", Supported: false, Details: "autostart not implemented on this OS"}, nil
}

func enableOS(_, _ string) (Status, error) {
	return Status{Method: "unsupported", Supported: false, Details: "autostart not implemented on this OS"}, nil
}

func disableOS(_ string) (Status, error) {
	return Status{Method: "unsupported", Supported: false, Details: "autostart not implemented on this OS"}, nil
}
