// Command listen waits for a wake signal for one MAC address, like a sleeping network card.
package main

import (
	"bytes"
	"log"
	"net"
	"os"

	"snooze/controller/internal/wol"
)

func main() {
	want, err := wol.Packet(os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	conn, err := net.ListenPacket("udp4", ":9")
	if err != nil {
		log.Fatal(err)
	}
	for buf := make([]byte, 1500); ; {
		n, from, err := conn.ReadFrom(buf)
		if err != nil {
			log.Fatal(err)
		}
		if bytes.Equal(buf[:n], want) {
			log.Printf("wake signal from %s", from)
			return
		}
	}
}
