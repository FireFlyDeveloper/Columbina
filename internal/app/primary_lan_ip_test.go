package app

import "testing"

func TestSelectPrimaryLANIP(t *testing.T) {
	tests := []struct {
		name        string
		ips         []string
		routeSource string
		want        string
	}{
		{
			name:        "uses default-route interface",
			ips:         []string{"10.0.0.2", "192.0.2.99", "172.17.0.1"},
			routeSource: "192.0.2.99",
			want:        "192.0.2.99",
		},
		{
			name: "falls back to first address when route is unavailable",
			ips:  []string{"10.0.0.2", "192.0.2.99"},
			want: "10.0.0.2",
		},
		{
			name: "falls back to loopback when no LAN address exists",
			want: "127.0.0.1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := selectPrimaryLANIP(tt.ips, tt.routeSource); got != tt.want {
				t.Fatalf("selectPrimaryLANIP(%v, %q) = %q, want %q", tt.ips, tt.routeSource, got, tt.want)
			}
		})
	}
}
