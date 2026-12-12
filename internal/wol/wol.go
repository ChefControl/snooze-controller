// Package wol sends Wake-on-LAN magic packets.
package wol

import (
	"encoding/hex"
	"fmt"
	"net"
	"strings"
)

// Send sends a magic packet for mac to each broadcast address, on ports 9 and 7.
func Send(mac string, broadcasts []string) error {
	raw, err := hex.DecodeString(strings.NewReplacer(":", "", "-", "").Replace(mac))
	if err != nil || len(raw) != 6 {
		return fmt.Errorf("bad MAC %q", mac)
	}
	pkt := make([]byte, 0, 102)
	for i := 0; i < 6; i++ {
		pkt = append(pkt, 0xff)
	}
	for i := 0; i < 16; i++ {
		pkt = append(pkt, raw...)
	}
	var lastErr error
	sent := 0
	for _, b := range broadcasts {
		for _, port := range []string{"9", "7"} {
			conn, err := net.Dial("udp4", net.JoinHostPort(b, port))
			if err != nil {
				lastErr = err
				continue
			}
			if _, err := conn.Write(pkt); err != nil {
				lastErr = err
			} else {
				sent++
			}
			conn.Close()
		}
	}
	if sent == 0 {
		return fmt.Errorf("no wake packet sent: %v", lastErr)
	}
	return nil
}
