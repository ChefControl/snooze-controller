// Package wol sends Wake-on-LAN signals.
package wol

import (
	"bytes"
	"errors"
	"net"
	"net/netip"

	"snooze/controller/internal/netcard"
)

// Packet is the magic packet for a MAC address: six 0xff bytes, then the address sixteen times.
func Packet(mac string) ([]byte, error) {
	mac, err := netcard.ParseMAC(mac)
	if err != nil {
		return nil, err
	}
	raw, _ := net.ParseMAC(mac)
	return append(bytes.Repeat([]byte{0xff}, 6), bytes.Repeat(raw, 16)...), nil
}

// Send sends a wake signal for mac to each broadcast address, on ports 9 and 7. It fails only if
// none could be sent.
func Send(mac string, broadcasts []string) error {
	pkt, err := Packet(mac)
	if err != nil {
		return err
	}
	sent := false
	errs := []error{errors.New("no wake signal sent")}
	for _, b := range broadcasts {
		for _, port := range []string{"9", "7"} {
			conn, err := net.Dial("udp4", net.JoinHostPort(b, port))
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if _, err = conn.Write(pkt); err != nil {
				errs = append(errs, err)
			} else {
				sent = true
			}
			conn.Close()
		}
	}
	if !sent {
		return errors.Join(errs...)
	}
	return nil
}

// Broadcasts lists the broadcast address of every network this host is on, and the general one.
func Broadcasts() []string {
	out := []string{"255.255.255.255"}
	ifaces, _ := net.Interfaces()
	for _, i := range ifaces {
		if i.Flags&net.FlagUp == 0 || i.Flags&net.FlagBroadcast == 0 {
			continue
		}
		addrs, _ := i.Addrs()
		for _, a := range addrs {
			if p, err := netip.ParsePrefix(a.String()); err == nil {
				if b, ok := broadcast(p); ok {
					out = append(out, b.String())
				}
			}
		}
	}
	return out
}

func broadcast(p netip.Prefix) (netip.Addr, bool) {
	if !p.Addr().Is4() || p.Bits() > 30 {
		return netip.Addr{}, false
	}
	b := p.Addr().As4()
	for i := p.Bits(); i < 32; i++ {
		b[i/8] |= 0x80 >> (i % 8)
	}
	return netip.AddrFrom4(b), true
}
