package activator

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// probePod runs the readiness probes that are already in the pod's settings, once and now. Right after
// a wake, Kubernetes can still show a pod as ready from before it slept.
func probePod(ctx context.Context, b backend, port string, awakeSince time.Time) error {
	n := 0
	for _, c := range containers(b.pod) {
		if c.ReadinessProbe == nil {
			continue
		}
		n++
		if err := probe(ctx, b.pod, c, awakeSince); err != nil {
			return fmt.Errorf("container %s: %w", c.Name, err)
		}
	}
	if n > 0 {
		return nil
	}
	// Without a readiness probe, the least that has to work is a connection.
	return dialCheck(ctx, b.addr(port), 2*time.Second)
}

// containers lists the pod's containers, including the init containers that keep running beside them.
func containers(p *corev1.Pod) []corev1.Container {
	out := p.Spec.Containers
	for _, c := range p.Spec.InitContainers {
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			out = append(out[:len(out):len(out)], c)
		}
	}
	return out
}

func probe(ctx context.Context, p *corev1.Pod, c corev1.Container, awakeSince time.Time) error {
	rp := c.ReadinessProbe
	timeout := time.Duration(max(rp.TimeoutSeconds, 1)) * time.Second
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	switch {
	case rp.HTTPGet != nil:
		return probeHTTP(ctx, p, c, rp.HTTPGet)
	case rp.TCPSocket != nil:
		port, err := portOf(c, rp.TCPSocket.Port)
		if err != nil {
			return err
		}
		return dialCheck(ctx, net.JoinHostPort(hostOf(rp.TCPSocket.Host, p), port), timeout)
	case rp.GRPC != nil:
		service := ""
		if rp.GRPC.Service != nil {
			service = *rp.GRPC.Service
		}
		return probeGRPC(ctx, net.JoinHostPort(p.Status.PodIP, strconv.Itoa(int(rp.GRPC.Port))), service)
	}
	// A command inside the pod can't be run from outside. The kubelet runs it, but writes the result
	// only when it changes. So: it changed since the wake, or there was time for it to change.
	if !podReady(p) {
		return errors.New("its probe command fails")
	}
	enough := time.Duration(max(rp.PeriodSeconds, 1)*max(rp.FailureThreshold, 1))*time.Second + timeout
	if awakeSince.IsZero() || time.Since(awakeSince) >= enough {
		return nil
	}
	for _, cond := range p.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.LastTransitionTime.After(awakeSince) {
			return nil
		}
	}
	return errors.New("waiting for a fresh result of its probe command")
}

func hostOf(host string, p *corev1.Pod) string {
	if host != "" {
		return host
	}
	return p.Status.PodIP
}

func portOf(c corev1.Container, port intstr.IntOrString) (string, error) {
	if port.Type == intstr.Int {
		return strconv.Itoa(port.IntValue()), nil
	}
	for _, cp := range c.Ports {
		if cp.Name == port.StrVal {
			return strconv.Itoa(int(cp.ContainerPort)), nil
		}
	}
	if _, err := strconv.Atoi(port.StrVal); err == nil {
		return port.StrVal, nil
	}
	return "", fmt.Errorf("its probe names an unknown port %q", port.StrVal)
}

func dialCheck(ctx context.Context, addr string, timeout time.Duration) error {
	conn, err := (&net.Dialer{Timeout: timeout}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return errors.New("it doesn't accept connections")
	}
	conn.Close()
	return nil
}

// probeClient behaves like the kubelet: a new connection each time, and any certificate will do.
var probeClient = &http.Client{
	Transport: &http.Transport{DisableKeepAlives: true, TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

func probeHTTP(ctx context.Context, p *corev1.Pod, c corev1.Container, g *corev1.HTTPGetAction) error {
	port, err := portOf(c, g.Port)
	if err != nil {
		return err
	}
	scheme := "http"
	if g.Scheme == corev1.URISchemeHTTPS {
		scheme = "https"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, scheme+"://"+net.JoinHostPort(hostOf(g.Host, p), port)+"/"+strings.TrimPrefix(g.Path, "/"), nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "snooze-readiness-probe")
	for _, h := range g.HTTPHeaders {
		if strings.EqualFold(h.Name, "Host") {
			req.Host = h.Value
			continue
		}
		req.Header.Add(h.Name, h.Value)
	}
	resp, err := probeClient.Do(req)
	if err != nil {
		return errors.New("no answer to its readiness probe")
	}
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		return fmt.Errorf("its readiness probe answers %d", resp.StatusCode)
	}
	return nil
}

var grpcClient = func() *http.Client {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	return &http.Client{Transport: &http.Transport{Protocols: &p, DisableKeepAlives: true}}
}()

// probeGRPC calls the standard grpc.health.v1.Health/Check. The message is small enough to write and
// read by hand: a request with field 1 (service), and an answer with field 1 (status), where 1 is SERVING.
func probeGRPC(ctx context.Context, addr, service string) error {
	msg := []byte(nil)
	if service != "" {
		msg = append(binary.AppendUvarint([]byte{0x0a}, uint64(len(service))), service...)
	}
	frame := append(binary.BigEndian.AppendUint32([]byte{0}, uint32(len(msg))), msg...)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/grpc.health.v1.Health/Check", bytes.NewReader(frame))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("TE", "trailers")
	resp, err := grpcClient.Do(req)
	if err != nil {
		return errors.New("no answer to its gRPC readiness probe")
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil || resp.StatusCode != http.StatusOK || !bytes.Equal(body, []byte{0, 0, 0, 0, 2, 0x08, 1}) {
		return errors.New("its gRPC readiness probe doesn't say SERVING")
	}
	return nil
}
