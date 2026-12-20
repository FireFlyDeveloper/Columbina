package icons

import _ "embed"

// AppIconSVG is the scalable cobalt rounded-square C+node brand mark.
//
//go:embed columbina.svg
var AppIconSVG []byte

// AppIconPNG is the 256x256 PNG application icon (used for Linux hicolor icon theme).
//
//go:embed columbina.png
var AppIconPNG []byte

// AppIconICO is the multi-resolution Windows .ico asset (16/32/48/64/128/256).
//
//go:embed columbina.ico
var AppIconICO []byte

// TrayActivePNG is the 64x64 active/running system tray icon (cobalt + emerald dot).
//
//go:embed tray_active.png
var TrayActivePNG []byte

// TrayPausedPNG is the 64x64 paused system tray icon (slate + amber dot).
//
//go:embed tray_paused.png
var TrayPausedPNG []byte
