package netcard

import (
	"os"
	"path/filepath"
	"testing"
)

const (
	v4Header = "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT\n"
	mac1     = "02:00:00:00:00:01"
	mac2     = "02:00:00:00:00:02"
)

func v4(iface, metric string) string {
	return iface + "\t00000000\t010200C0\t0003\t0\t0\t" + metric + "\t00000000\t0\t0\t0\n"
}

func TestFind(t *testing.T) {
	type nic struct {
		mac           string
		virtual, wifi bool
		upper         string
		perm          string
	}
	for _, c := range []struct {
		name   string
		nics   map[string]nic
		route  string
		route6 string
		want   Card
		fails  bool
	}{
		{name: "one cable", nics: map[string]nic{"eth0": {mac: mac1}, "cni0": {mac: mac2, virtual: true}},
			route: v4("eth0", "100"), want: Card{Interface: "eth0", MAC: mac1}},
		{name: "a cable before Wi-Fi, whatever the metric", nics: map[string]nic{"eth0": {mac: mac1}, "wlan0": {mac: mac2, wifi: true}},
			route: v4("wlan0", "50") + v4("eth0", "100"), want: Card{Interface: "eth0", MAC: mac1}},
		{name: "only Wi-Fi leads to the router", nics: map[string]nic{"eth0": {mac: mac1}, "wlan0": {mac: mac2, wifi: true}},
			route: v4("wlan0", "600"), want: Card{Interface: "wlan0", MAC: mac2, WiFi: true}},
		{name: "two cables, the better route", nics: map[string]nic{"eth0": {mac: mac1}, "eth1": {mac: mac2}},
			route: v4("eth0", "200") + v4("eth1", "100"), want: Card{Interface: "eth1", MAC: mac2}},
		{name: "behind a bridge", nics: map[string]nic{"eth0": {mac: mac1, upper: "br0"}, "br0": {mac: mac2, virtual: true}, "eth1": {mac: mac2}},
			route: v4("br0", "0"), want: Card{Interface: "eth0", MAC: mac1}},
		{name: "in a bond, with its own address", nics: map[string]nic{"eth0": {mac: mac2, upper: "bond0", perm: mac1}, "bond0": {mac: mac2, virtual: true}},
			route: v4("bond0", "0"), want: Card{Interface: "eth0", MAC: mac1}},
		{name: "IPv6 only", nics: map[string]nic{"eth0": {mac: mac1}},
			route6: "00000000000000000000000000000000 00 00000000000000000000000000000000 00 fe800000000000000000000000000001 00000400 00000001 00000000 00000003     eth0\n" +
				"00000000000000000000000000000000 00 00000000000000000000000000000000 00 00000000000000000000000000000000 ffffffff 00000001 00000000 00200200       lo\n",
			want: Card{Interface: "eth0", MAC: mac1}},
		{name: "no router", nics: map[string]nic{"eth0": {mac: mac1}}, fails: true},
		{name: "the router is behind a tunnel", nics: map[string]nic{"eth0": {mac: mac1}, "tun0": {mac: mac2, virtual: true}}, route: v4("tun0", "0"), fails: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			sys, proc := t.TempDir(), t.TempDir()
			write := func(p, s string) {
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			for name, n := range c.nics {
				dir := filepath.Join(sys, "class", "net", name)
				write(filepath.Join(dir, "address"), n.mac+"\n")
				if !n.virtual {
					write(filepath.Join(dir, "device", "vendor"), "x")
				}
				if n.wifi {
					write(filepath.Join(dir, "phy80211", "name"), "phy0")
				}
				if n.upper != "" {
					if err := os.Symlink("../"+n.upper, filepath.Join(dir, "upper_"+n.upper)); err != nil {
						t.Fatal(err)
					}
				}
				if n.perm != "" {
					write(filepath.Join(dir, "bonding_slave", "perm_hwaddr"), n.perm)
				}
			}
			write(filepath.Join(proc, "net", "route"), v4Header+c.route)
			if c.route6 != "" {
				write(filepath.Join(proc, "net", "ipv6_route"), c.route6)
			}
			got, err := Find(sys, proc)
			got.metric = 0
			if (err != nil) != c.fails || got != c.want {
				t.Errorf("got %+v, %v; want %+v", got, err, c.want)
			}
		})
	}
}

func TestParseMAC(t *testing.T) {
	if m, err := ParseMAC("02-00-00-00-00-0A"); err != nil || m != "02:00:00:00:00:0a" {
		t.Errorf("got %q, %v", m, err)
	}
	for _, bad := range []string{"", "x", "00:00:00:00:00:00", "ff:ff:ff:ff:ff:ff", "02:00:00:00:00:00:00:01", mac1 + "; rm"} {
		if _, err := ParseMAC(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}
