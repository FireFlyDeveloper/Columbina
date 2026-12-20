//go:build windows

package desktop

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"unsafe"
)

var (
	kernel32               = syscall.NewLazyDLL("kernel32.dll")
	user32                 = syscall.NewLazyDLL("user32.dll")
	procGetConsoleWindow   = kernel32.NewProc("GetConsoleWindow")
	procGetConsoleProcList = kernel32.NewProc("GetConsoleProcessList")
	procShowWindow         = user32.NewProc("ShowWindow")
)

const swHide = 0

// HideDetachedConsole hides the console window when columbina.exe is launched via Explorer
// double-click or Windows login autostart (process list count <= 1), leaving PowerShell/CMD intact.
func HideDetachedConsole() {
	var pids [4]uint32
	n, _, _ := procGetConsoleProcList.Call(uintptr(unsafe.Pointer(&pids[0])), uintptr(len(pids)))
	if n > 1 {
		return
	}
	hwnd, _, _ := procGetConsoleWindow.Call()
	if hwnd != 0 {
		_, _, _ = procShowWindow.Call(hwnd, swHide)
	}
}

// OpenAppWindow opens url in a dedicated Chromium/Edge app-mode window when available,
// falling back to the system default browser.
func OpenAppWindow(url string) error {
	candidates := []string{
		filepath.Join(os.Getenv("ProgramFiles(x86)"), "Microsoft", "Edge", "Application", "msedge.exe"),
		filepath.Join(os.Getenv("ProgramFiles"), "Microsoft", "Edge", "Application", "msedge.exe"),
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
			if err := cmd.Start(); err == nil {
				return nil
			}
		}
	}
	for _, name := range []string{"msedge.exe", "chrome.exe"} {
		if bin, err := exec.LookPath(name); err == nil {
			if err := exec.Command(bin, "--app="+url).Start(); err == nil {
				return nil
			}
		}
	}
	return exec.Command("rundll32", "url.dll,FileProtocolHandler", url).Start()
}
