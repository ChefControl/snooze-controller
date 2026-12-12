// Package access decides who may talk to the controller: callers on its own host (the source
// allowlist) and, for requests Traefik forwards, which API key they carry.
//
// The controller runs on the host network so its wake packets reach the LAN, which also puts its
// port on every interface of the host. Only callers on the host itself may use it: the host's own
// addresses (the kubelet's probes, a curl on the host) and the allowed CIDRs, normally the host's
// pod subnet, where Traefik's ForwardAuth comes from. Everyone else gets 403 before any handler
// runs, so nothing off the host can wake a node or count as activity except through Traefik.
package access

import (
	"log"
	"net"
	"net/http"
	"net/netip"
)

// AllowedSource reports whether addr may call the controller.
func AllowedSource(addr netip.Addr, local []netip.Addr, cidrs []netip.Prefix) bool {
	addr = addr.Unmap()
	if !addr.IsValid() {
		return false
	}
	if addr.IsLoopback() {
		return true
	}
	for _, l := range local {
		if l.Unmap() == addr {
			return true
		}
	}
	for _, p := range cidrs {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// LocalAddrs lists this host's own addresses. It is read on every call, so an interface that comes
// up later (Tailscale, cni0) needs no restart.
func LocalAddrs() []netip.Addr {
	ifas, err := net.InterfaceAddrs()
	if err != nil {
		return nil
	}
	out := make([]netip.Addr, 0, len(ifas))
	for _, a := range ifas {
		if n, ok := a.(*net.IPNet); ok {
			if ip, ok := netip.AddrFromSlice(n.IP); ok {
				out = append(out, ip.Unmap())
			}
		}
	}
	return out
}

func ParsePrefixes(ss []string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(ss))
	for _, s := range ss {
		p, err := netip.ParsePrefix(s)
		if err != nil {
			panic("SNOOZE_ALLOW_CIDRS: " + err.Error())
		}
		out = append(out, p.Masked())
	}
	return out
}

// OnlyLocal wraps h so that callers outside AllowedSource get 403.
func OnlyLocal(h http.Handler, cidrs []netip.Prefix) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ap, err := netip.ParseAddrPort(r.RemoteAddr)
		if err != nil || !AllowedSource(ap.Addr(), LocalAddrs(), cidrs) {
			log.Printf("refused %s %s from %s: not local", r.Method, r.URL.Path, r.RemoteAddr)
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		h.ServeHTTP(w, r)
	})
}
