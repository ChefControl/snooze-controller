package access

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
)

func TestAllowedSource(t *testing.T) {
	local := []netip.Addr{
		netip.MustParseAddr("192.0.2.61"),  // wlan0
		netip.MustParseAddr("100.64.0.40"), // tailscale0
		netip.MustParseAddr("10.42.0.1"),   // cni0
	}
	cidrs := ParsePrefixes([]string{"10.42.0.0/24"})
	cases := []struct {
		ip   string
		want bool
	}{
		{"127.0.0.1", true},
		{"::1", true},
		{"192.0.2.61", true},        // the host itself, e.g. kubelet probes
		{"::ffff:192.0.2.61", true}, // as a dual-stack listener reports it
		{"10.42.0.12", true},        // Traefik's pod on the host
		{"::ffff:10.42.0.12", true},
		{"10.42.1.11", false},   // a pod on another node
		{"192.0.2.58", false},   // the sleeping node
		{"192.0.2.20", false},   // anything else on the LAN
		{"100.64.0.101", false}, // another Tailscale device
		{"172.17.0.2", false},   // a Docker container on the host
	}
	for _, c := range cases {
		if got := AllowedSource(netip.MustParseAddr(c.ip), local, cidrs); got != c.want {
			t.Errorf("AllowedSource(%s) = %v, want %v", c.ip, got, c.want)
		}
	}
}

func TestOnlyLocal(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	h := OnlyLocal(ok, ParsePrefixes([]string{"10.42.0.0/24"}))
	for addr, want := range map[string]int{
		"10.42.0.12:5000": http.StatusOK,
		"127.0.0.1:5000":  http.StatusOK,
		"192.0.2.20:5000": http.StatusForbidden,
		"garbage":         http.StatusForbidden,
	} {
		r := httptest.NewRequest("GET", "/auth", nil)
		r.RemoteAddr = addr
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("%s: got %d, want %d", addr, w.Code, want)
		}
	}
}
