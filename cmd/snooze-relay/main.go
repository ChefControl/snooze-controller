// Command snooze-relay sends wake signals to the machines on its own network. It runs on an
// always-on node there. See docs/architecture.md.
package main

import (
	"log"

	"k8s.io/client-go/kubernetes"

	"snooze/controller/internal/boot"
	"snooze/controller/internal/relay"
	"snooze/controller/internal/wol"
)

func main() {
	cs, err := kubernetes.NewForConfig(boot.Cluster())
	if err != nil {
		log.Fatal(err)
	}
	node := boot.Env("SNOOZE_NODE", "")
	if node == "" {
		log.Fatal("SNOOZE_NODE is not set: it must name the node this runs on")
	}
	fixed := boot.Split(boot.Env("SNOOZE_BROADCAST", ""))
	ctx, stop := boot.Context()
	defer stop()
	relay.New(relay.Config{
		Node:        node,
		Namespace:   boot.Env("SNOOZE_NAMESPACE", "snooze-system"),
		ResendEvery: boot.EnvDur("SNOOZE_RESEND", "5s"),
		ReportEvery: boot.EnvDur("SNOOZE_REPORT", "10s"),
		Check:       boot.EnvDur("SNOOZE_CHECK", "500ms"),
		Send: func(mac string) error {
			to := fixed
			if len(to) == 0 {
				to = wol.Broadcasts() // read each time, so a network that comes up later counts too
			}
			return wol.Send(mac, to)
		},
	}, cs).Run(ctx)
}
