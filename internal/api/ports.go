package api

import (
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
)

// Two ConfigMaps in snooze's own namespace connect the controller and the activator. Nobody else can
// write them: neither the owners of other namespaces nor the relays.
const (
	PortsMap = "snooze-ports" // written by the controller: which port belongs to which service
	portsKey = "ports"

	ReportMap = "snooze-activator" // written by the activator
	ReportKey = "reported"         // everything until this time is on the wake requests
)

// Port is where the activator listens for one port of a managed service.
type Port struct {
	Number      int32  `json:"number"`
	AppProtocol string `json:"appProtocol,omitempty"`
}

// Ports holds them by service (namespace/name) and by the name of the service's port.
type Ports map[string]map[string]Port

func ReadPorts(cm *corev1.ConfigMap) (Ports, error) {
	p := Ports{}
	if text := cm.Data[portsKey]; text != "" {
		if err := json.Unmarshal([]byte(text), &p); err != nil {
			return Ports{}, fmt.Errorf("ConfigMap %s: %w", cm.Name, err)
		}
	}
	return p, nil
}

func (p Ports) Data() map[string]string {
	b, _ := json.Marshal(p) // maps of plain values can't fail
	return map[string]string{portsKey: string(b)}
}
