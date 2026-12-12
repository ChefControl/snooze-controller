package main

import (
	"net"
	"net/http"
	"net/netip"
)

// The controller runs on the host network so its wake packets reach the LAN, which also puts its
// port on every interface of the Pi: the LAN and Tailscale. Only callers on the Pi itself may use it:
// the Pi's own addresses (the kubelet's probes, a curl on the Pi) and the allowed CIDRs, which are
// the Pi's pod subnet, where Traefik's ForwardAuth comes from. Everyone else gets 403 before any
// handler runs, so nothing off the Pi can wake the PC or count as activity except through Traefik.

// allowedSource reports whether addr may call the controller.
func allowedSource(addr netip.Addr, local []netip.Addr, cidrs []netip.Prefix) bool {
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

// localAddrs lists this host's own addresses. It is read on every call, so an interface that comes
// up later (Tailscale, cni0) needs no restart.
func localAddrs() []netip.Addr {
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

func parsePrefixes(ss []string) []netip.Prefix {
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

// onlyFromPi wraps h so that callers outside allowedSource get 403.
func onlyFromPi(h http.Handler, cidrs []netip.Prefix) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ap, err := netip.ParseAddrPort(r.RemoteAddr)
		if err != nil || !allowedSource(ap.Addr(), localAddrs(), cidrs) {
			logf("refused %s %s from %s: not on the Pi", r.Method, r.URL.Path, r.RemoteAddr)
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		h.ServeHTTP(w, r)
	})
}
