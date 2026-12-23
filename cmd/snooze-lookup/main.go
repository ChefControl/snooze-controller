// Command snooze-lookup runs once per boot on a machine that can sleep, finds the network card to
// wake it with, and leaves the answer in its termination message. It has no access to the cluster.
package main

import (
	"encoding/json"
	"log"
	"os"

	"snooze/controller/internal/boot"
	"snooze/controller/internal/netcard"
)

func main() {
	card, err := netcard.Find("/sys", "/proc")
	if err != nil {
		log.Fatal(err)
	}
	out, _ := json.Marshal(card)
	log.Printf("found %s", out)
	if err := os.WriteFile(boot.Env("SNOOZE_RESULT", "/dev/termination-log"), out, 0o644); err != nil {
		log.Fatal(err)
	}
}
