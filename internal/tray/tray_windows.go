//go:build windows

package tray

import (
	"context"
	"fmt"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"

	"columbina/internal/idle"
	"columbina/internal/localipc"
	"columbina/internal/types"
)

// Options configures the Windows user-session tray helper.
type Options struct {
	IPCAddr   string
	Action    string // run, status, pause, resume, revoke
	OnOpenGUI func()
	OnQuit    func()
}

var (
	shell32                = syscall.NewLazyDLL("shell32.dll")
	user32                 = syscall.NewLazyDLL("user32.dll")
	kernel32               = syscall.NewLazyDLL("kernel32.dll")
	procShellNotifyIconW   = shell32.NewProc("Shell_NotifyIconW")
	procCreateWindowExW    = user32.NewProc("CreateWindowExW")
	procDefWindowProcW     = user32.NewProc("DefWindowProcW")
	procRegisterClassExW   = user32.NewProc("RegisterClassExW")
	procGetMessageW        = user32.NewProc("GetMessageW")
	procTranslateMessage   = user32.NewProc("TranslateMessage")
	procDispatchMessageW   = user32.NewProc("DispatchMessageW")
	procPostQuitMessage    = user32.NewProc("PostQuitMessage")
	procPostMessageW       = user32.NewProc("PostMessageW")
	procCreatePopupMenu    = user32.NewProc("CreatePopupMenu")
	procAppendMenuW        = user32.NewProc("AppendMenuW")
	procTrackPopupMenu     = user32.NewProc("TrackPopupMenu")
	procDestroyMenu        = user32.NewProc("DestroyMenu")
	procGetCursorPos       = user32.NewProc("GetCursorPos")
	procSetForegroundWin   = user32.NewProc("SetForegroundWindow")
	procLoadIconW          = user32.NewProc("LoadIconW")
	procGetModuleHandleW   = kernel32.NewProc("GetModuleHandleW")
)

const (
	nimAdd          = 0x00000000
	nimModify       = 0x00000001
	nimDelete       = 0x00000002
	nifMessage      = 0x00000001
	nifIcon         = 0x00000002
	nifTip          = 0x00000004
	idiApplication  = 32512
	wmApp           = 0x8000
	wmTrayIcon      = wmApp + 1
	wmDestroy       = 0x0002
	wmClose         = 0x0010
	wmLButtonUp     = 0x0202
	wmLButtonDblClk = 0x0203
	wmRButtonUp     = 0x0205
	mfString        = 0x0000
	mfSeparator     = 0x0800
	tpmReturnCmd    = 0x0100
	cmdOpenGUI      = 1000
	cmdPause        = 1001
	cmdResume       = 1002
	cmdRevoke       = 1003
	cmdExit         = 1004
)

type wndClassExW struct {
	CbSize        uint32
	Style         uint32
	LpfnWndProc   uintptr
	CbClsExtra    int32
	CbWndExtra    int32
	HInstance     windows.Handle
	HIcon         windows.Handle
	HCursor       windows.Handle
	HbrBackground windows.Handle
	LpszMenuName  *uint16
	LpszClassName *uint16
	HIconSm       windows.Handle
}

type point struct {
	X, Y int32
}

type msg struct {
	HWnd    windows.Handle
	Message uint32
	WParam  uintptr
	LParam  uintptr
	Time    uint32
	Pt      point
}

type notifyIconDataW struct {
	CbSize           uint32
	HWnd             windows.Handle
	UID              uint32
	UFlags           uint32
	UCallbackMessage uint32
	HIcon            windows.Handle
	SzTip            [128]uint16
}

// Run runs the Windows user-session tray helper (reporting GetLastInputInfo idle time to Session 0
// worker over local named pipe) or executes a one-shot control action.
func Run(ctx context.Context, opts Options) error {
	addr := opts.IPCAddr
	if addr == "" {
		addr = localipc.DefaultAddress("")
	}
	if opts.Action != "" && opts.Action != "run" && opts.Action != "watch" {
		resp, err := localipc.Send(ctx, addr, types.LocalIPCRequest{Action: opts.Action, Reason: "tray_user_action"})
		if err != nil {
			return err
		}
		fmt.Printf("ok=%v worker=%s status=%s paused=%v opted_in=%v msg=%s\n",
			resp.OK, resp.WorkerID, resp.Status, resp.Paused, resp.OptedIn, resp.Message)
		return nil
	}

	// Background idle reporter using Win32 GetLastInputInfo inside the interactive desktop session.
	go reportIdleLoop(ctx, addr)

	// Run Win32 message loop for system tray icon & Open / Pause Now / Resume / Revoke / Quit menu.
	className, _ := windows.UTF16PtrFromString("ColumbinaTrayWindow")
	hInst, _, _ := procGetModuleHandleW.Call(0)
	hIcon, _, _ := procLoadIconW.Call(0, idiApplication)

	var hwnd windows.Handle
	var nid notifyIconDataW

	wndProc := syscall.NewCallback(func(h windows.Handle, m uint32, wParam, lParam uintptr) uintptr {
		switch m {
		case wmTrayIcon:
			if (lParam == wmLButtonUp || lParam == wmLButtonDblClk) && opts.OnOpenGUI != nil {
				go opts.OnOpenGUI()
				return 0
			}
			if lParam == wmRButtonUp {
				menu, _, _ := procCreatePopupMenu.Call()
				if opts.OnOpenGUI != nil {
					oLabel, _ := windows.UTF16PtrFromString("Open Columbina")
					_, _, _ = procAppendMenuW.Call(menu, mfString, cmdOpenGUI, uintptr(unsafe.Pointer(oLabel)))
					_, _, _ = procAppendMenuW.Call(menu, mfSeparator, 0, 0)
				}
				pLabel, _ := windows.UTF16PtrFromString("Pause Now")
				rLabel, _ := windows.UTF16PtrFromString("Resume")
				rvLabel, _ := windows.UTF16PtrFromString("Revoke Pairing")
				eLabel, _ := windows.UTF16PtrFromString("Quit Columbina")
				_, _, _ = procAppendMenuW.Call(menu, mfString, cmdPause, uintptr(unsafe.Pointer(pLabel)))
				_, _, _ = procAppendMenuW.Call(menu, mfString, cmdResume, uintptr(unsafe.Pointer(rLabel)))
				_, _, _ = procAppendMenuW.Call(menu, mfSeparator, 0, 0)
				_, _, _ = procAppendMenuW.Call(menu, mfString, cmdRevoke, uintptr(unsafe.Pointer(rvLabel)))
				_, _, _ = procAppendMenuW.Call(menu, mfSeparator, 0, 0)
				_, _, _ = procAppendMenuW.Call(menu, mfString, cmdExit, uintptr(unsafe.Pointer(eLabel)))
				var pt point
				_, _, _ = procGetCursorPos.Call(uintptr(unsafe.Pointer(&pt)))
				_, _, _ = procSetForegroundWin.Call(uintptr(h))
				cmd, _, _ := procTrackPopupMenu.Call(menu, tpmReturnCmd, uintptr(pt.X), uintptr(pt.Y), 0, uintptr(h), 0)
				_, _, _ = procDestroyMenu.Call(menu)
				switch cmd {
				case cmdOpenGUI:
					if opts.OnOpenGUI != nil {
						go opts.OnOpenGUI()
					}
				case cmdPause:
					_, _ = localipc.Send(context.Background(), addr, types.LocalIPCRequest{Action: "pause", Reason: "tray_pause_now"})
				case cmdResume:
					_, _ = localipc.Send(context.Background(), addr, types.LocalIPCRequest{Action: "resume"})
				case cmdRevoke:
					_, _ = localipc.Send(context.Background(), addr, types.LocalIPCRequest{Action: "revoke", Reason: "tray_revoke"})
				case cmdExit:
					if opts.OnQuit != nil {
						go opts.OnQuit()
					}
					_, _, _ = procPostQuitMessage.Call(0)
				}
			}
			return 0
		case wmClose:
			_, _, _ = procShellNotifyIconW.Call(nimDelete, uintptr(unsafe.Pointer(&nid)))
			_, _, _ = procPostQuitMessage.Call(0)
			return 0
		case wmDestroy:
			_, _, _ = procShellNotifyIconW.Call(nimDelete, uintptr(unsafe.Pointer(&nid)))
			_, _, _ = procPostQuitMessage.Call(0)
			return 0
		}
		ret, _, _ := procDefWindowProcW.Call(uintptr(h), uintptr(m), wParam, lParam)
		return ret
	})

	wc := wndClassExW{
		CbSize:        uint32(unsafe.Sizeof(wndClassExW{})),
		LpfnWndProc:   wndProc,
		HInstance:     windows.Handle(hInst),
		HIcon:         windows.Handle(hIcon),
		LpszClassName: className,
	}
	_, _, _ = procRegisterClassExW.Call(uintptr(unsafe.Pointer(&wc)))

	title, _ := windows.UTF16PtrFromString("Columbina Tray")
	ret, _, err := procCreateWindowExW.Call(0, uintptr(unsafe.Pointer(className)), uintptr(unsafe.Pointer(title)), 0, 0, 0, 0, 0, 0, 0, hInst, 0)
	if ret == 0 {
		return fmt.Errorf("CreateWindowExW failed: %w", err)
	}
	hwnd = windows.Handle(ret)

	// Exit message loop cleanly when context is canceled.
	go func() {
		<-ctx.Done()
		_, _, _ = procPostMessageW.Call(uintptr(hwnd), wmClose, 0, 0)
	}()

	nid = notifyIconDataW{
		CbSize:           uint32(unsafe.Sizeof(notifyIconDataW{})),
		HWnd:             hwnd,
		UID:              1,
		UFlags:           nifMessage | nifIcon | nifTip,
		UCallbackMessage: wmTrayIcon,
		HIcon:            windows.Handle(hIcon),
	}
	setTip(&nid, "Columbina — Consent-Based Compute")
	_, _, _ = procShellNotifyIconW.Call(nimAdd, uintptr(unsafe.Pointer(&nid)))
	defer func() {
		_, _, _ = procShellNotifyIconW.Call(nimDelete, uintptr(unsafe.Pointer(&nid)))
	}()

	var m msg
	for {
		if ctx.Err() != nil {
			return nil
		}
		r, _, _ := procGetMessageW.Call(uintptr(unsafe.Pointer(&m)), 0, 0, 0)
		if int32(r) <= 0 {
			return nil
		}
		_, _, _ = procTranslateMessage.Call(uintptr(unsafe.Pointer(&m)))
		_, _, _ = procDispatchMessageW.Call(uintptr(unsafe.Pointer(&m)))
	}
}

func setTip(nid *notifyIconDataW, text string) {
	u16, err := windows.UTF16FromString(text)
	if err != nil {
		return
	}
	for i := range nid.SzTip {
		nid.SzTip[i] = 0
	}
	copy(nid.SzTip[:len(nid.SzTip)-1], u16)
}

func reportIdleLoop(ctx context.Context, addr string) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		idleDur, err := idle.GetInteractiveIdleDuration()
		if err == nil {
			sec := int(idleDur.Seconds())
			userActive := sec < 15
			_, _ = localipc.Send(ctx, addr, types.LocalIPCRequest{
				Action:      "report_idle",
				IdleSeconds: sec,
				UserActive:  userActive,
				Source:      "windows_getlastinputinfo",
			})
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
