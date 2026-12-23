// Package netcard finds the network card that a Wake-on-LAN signal for this machine must be sent to.
package netcard

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// Card is what the lookup job reports, as JSON in its termination message.
type Card struct {
	Interface string `json:"interface"`
	MAC       string `json:"mac"`
	WiFi      bool   `json:"wifi,omitempty"`

	metric uint64
}

// ParseMAC accepts a 6-byte address and returns it in its usual form.
func ParseMAC(s string) (string, error) {
	m, err := net.ParseMAC(s)
	if err != nil || len(m) != 6 {
		return "", fmt.Errorf("bad MAC address %q", s)
	}
	if m.String() == "00:00:00:00:00:00" || m[0]&1 == 1 {
		return "", fmt.Errorf("%s is not the address of a network card", m)
	}
	return m.String(), nil
}

// Find picks the card: a real one, not a virtual one, that leads to the router, and a cable before
// Wi-Fi. sys and proc are /sys and /proc. The job runs in the host's network, so both show the
// machine's own cards and routes.
func Find(sys, proc string) (Card, error) {
	routes, err := defaultRoutes(proc)
	if err != nil {
		return Card{}, err
	}
	if len(routes) == 0 {
		return Card{}, errors.New("this machine has no route to a router")
	}
	netDir := filepath.Join(sys, "class", "net")
	entries, err := os.ReadDir(netDir)
	if err != nil {
		return Card{}, err
	}
	var cards []Card
	for _, e := range entries {
		dir := filepath.Join(netDir, e.Name())
		if !exists(filepath.Join(dir, "device")) {
			continue // bridges, tunnels, container and VPN interfaces have no device behind them
		}
		metric, ok := leads(netDir, e.Name(), routes, 0)
		if !ok {
			continue
		}
		// A card in a bond can carry the bond's address; its own is kept here.
		raw, err := os.ReadFile(filepath.Join(dir, "bonding_slave", "perm_hwaddr"))
		if err != nil {
			if raw, err = os.ReadFile(filepath.Join(dir, "address")); err != nil {
				continue
			}
		}
		mac, err := ParseMAC(strings.TrimSpace(string(raw)))
		if err != nil {
			continue
		}
		cards = append(cards, Card{Interface: e.Name(), MAC: mac, metric: metric,
			WiFi: exists(filepath.Join(dir, "wireless")) || exists(filepath.Join(dir, "phy80211"))})
	}
	if len(cards) == 0 {
		return Card{}, errors.New("no real network card leads to the router")
	}
	return slices.MinFunc(cards, func(a, b Card) int {
		switch {
		case a.WiFi != b.WiFi && b.WiFi:
			return -1
		case a.WiFi != b.WiFi:
			return 1
		case a.metric != b.metric && a.metric < b.metric:
			return -1
		case a.metric != b.metric:
			return 1
		}
		return strings.Compare(a.Interface, b.Interface)
	}), nil
}

// leads says whether the route to the router goes out through this interface, directly or through
// what is built on top of it: a bridge, a bond or a VLAN.
func leads(netDir, name string, routes map[string]uint64, depth int) (uint64, bool) {
	if m, ok := routes[name]; ok {
		return m, true
	}
	if depth > 4 {
		return 0, false
	}
	uppers, _ := filepath.Glob(filepath.Join(netDir, name, "upper_*"))
	for _, u := range uppers {
		if m, ok := leads(netDir, strings.TrimPrefix(filepath.Base(u), "upper_"), routes, depth+1); ok {
			return m, true
		}
	}
	return 0, false
}

// defaultRoutes lists the interfaces with a default route and the best metric of each.
func defaultRoutes(proc string) (map[string]uint64, error) {
	routes := map[string]uint64{}
	add := func(iface, metric string, base int) {
		m, err := strconv.ParseUint(metric, base, 64)
		if err != nil || iface == "lo" {
			return
		}
		if old, ok := routes[iface]; !ok || m < old {
			routes[iface] = m
		}
	}
	v4, err := os.ReadFile(filepath.Join(proc, "net", "route"))
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(string(v4), "\n") {
		// Iface Destination Gateway Flags RefCnt Use Metric Mask ...
		if f := strings.Fields(line); len(f) >= 8 && f[1] == "00000000" && f[7] == "00000000" {
			add(f[0], f[6], 10)
		}
	}
	v6, _ := os.ReadFile(filepath.Join(proc, "net", "ipv6_route")) // absent without IPv6
	for _, line := range strings.Split(string(v6), "\n") {
		// destination prefix source prefix gateway metric refcnt use flags iface
		if f := strings.Fields(line); len(f) >= 10 && f[1] == "00" && strings.Trim(f[0], "0") == "" && strings.Trim(f[4], "0") != "" {
			add(f[9], f[5], 16)
		}
	}
	return routes, nil
}

func exists(p string) bool {
	_, err := os.Lstat(p)
	return err == nil
}
