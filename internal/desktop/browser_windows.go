//go:build windows

package desktop

import (
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/windows"
)

var (
	kernel32          = syscall.NewLazyDLL("kernel32.dll")
	procAttachConsole = kernel32.NewProc("AttachConsole")
)

const attachParentProcess = ^uintptr(0) // (DWORD)-1

// HideDetachedConsole is a no-op because Windows builds use -H=windowsgui and never spawn a console window.
func HideDetachedConsole() {}

// EnsureDesktopEntry is a no-op on Windows.
func EnsureDesktopEntry(_ string) {}

// AttachParentConsoleIfCLI attaches to the caller's existing PowerShell/CMD console when running
// optional CLI subcommands from a -H=windowsgui binary. It never creates a new console window.
func AttachParentConsoleIfCLI() {
	r, _, _ := procAttachConsole.Call(attachParentProcess)
	if r == 0 {
		return
	}
	if h, err := windows.GetStdHandle(windows.STD_OUTPUT_HANDLE); err != nil || h == 0 || h == windows.InvalidHandle {
		if f, oErr := os.OpenFile("CONOUT$", os.O_WRONLY, 0); oErr == nil {
			os.Stdout = f
			os.Stderr = f
			log.SetOutput(f)
			return
		}
	}
	if h, err := windows.GetStdHandle(windows.STD_ERROR_HANDLE); err != nil || h == 0 || h == windows.InvalidHandle {
		if f, oErr := os.OpenFile("CONOUT$", os.O_WRONLY, 0); oErr == nil {
			os.Stderr = f
			log.SetOutput(f)
		}
	}
}

// OpenAppWindow opens url in a dedicated Chromium/Edge app-mode window when available,
// falling back to the system default browser without flashing any console window.
func OpenAppWindow(url string) error {
	candidates := []string{
		filepath.Join(os.Getenv("ProgramFiles(x86)"), "Microsoft", "Edge", "Application", "msedge.exe"),
		filepath.Join(os.Getenv("ProgramFiles"), "Microsoft", "Edge", "Application", "msedge.exe"),
		filepath.Join(os.Getenv("LOCALAPPDATA"), "Microsoft", "Edge", "Application", "msedge.exe"),
		filepath.Join(os.Getenv("ProgramFiles"), "Google", "Chrome", "Application", "chrome.exe"),
		filepath.Join(os.Getenv("ProgramFiles(x86)"), "Google", "Chrome", "Application", "chrome.exe"),
		filepath.Join(os.Getenv("LOCALAPPDATA"), "Google", "Chrome", "Application", "chrome.exe"),
	}
	for _, bin := range candidates {
		if bin == "" {
			continue
		}
		if st, err := os.Stat(bin); err == nil && !st.IsDir() {
			cmd := exec.Command(bin, "--app="+url)
			cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
			if err := cmd.Start(); err == nil {
				return nil
			}
		}
	}
	for _, name := range []string{"msedge.exe", "chrome.exe"} {
		if bin, err := exec.LookPath(name); err == nil {
			cmd := exec.Command(bin, "--app="+url)
			cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
			if err := cmd.Start(); err == nil {
				return nil
			}
		}
	}
	cmd := exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
	return cmd.Start()
}
