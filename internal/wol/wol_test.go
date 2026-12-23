package wol

import (
	"bytes"
	"net/netip"
	"testing"
)

func TestPacket(t *testing.T) {
	p, err := Packet("02:00:00:00:00:0a")
	if err != nil || len(p) != 102 {
		t.Fatalf("%d bytes, %v", len(p), err)
	}
	if !bytes.Equal(p[:12], []byte{255, 255, 255, 255, 255, 255, 2, 0, 0, 0, 0, 10}) || !bytes.Equal(p[96:], p[6:12]) {
		t.Errorf("packet: % x", p)
	}
	if _, err := Packet("nonsense"); err == nil {
		t.Error("a bad address was accepted")
	}
}

func TestBroadcast(t *testing.T) {
	for in, want := range map[string]string{"192.0.2.17/24": "192.0.2.255", "10.1.2.3/8": "10.255.255.255", "192.0.2.17/28": "192.0.2.31"} {
		if b, ok := broadcast(netip.MustParsePrefix(in)); !ok || b.String() != want {
			t.Errorf("%s: got %s, want %s", in, b, want)
		}
	}
	for _, in := range []string{"192.0.2.1/32", "fe80::1/64"} {
		if _, ok := broadcast(netip.MustParsePrefix(in)); ok {
			t.Errorf("%s has no broadcast address", in)
		}
	}
}
