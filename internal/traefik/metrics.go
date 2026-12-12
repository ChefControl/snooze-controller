// Package traefik reads activity from Traefik's Prometheus metrics.
package traefik

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// OpenConnections sums traefik_open_connections for one entrypoint from Traefik's Prometheus endpoint.
func OpenConnections(ctx context.Context, url, entrypoint string) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("metrics: HTTP %d", resp.StatusCode)
	}
	return parseOpenConnections(bufio.NewScanner(resp.Body), entrypoint)
}

func parseOpenConnections(sc *bufio.Scanner, entrypoint string) (int, error) {
	want := `entrypoint="` + entrypoint + `"`
	total, found := 0.0, false
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "traefik_open_connections{") || !strings.Contains(line, want) {
			continue
		}
		f := strings.Fields(line)
		v, err := strconv.ParseFloat(f[len(f)-1], 64)
		if err != nil {
			return 0, err
		}
		total += v
		found = true
	}
	if err := sc.Err(); err != nil {
		return 0, err
	}
	if !found {
		// Traefik only reports an entrypoint once it has seen a connection; none yet means zero.
		return 0, nil
	}
	return int(total), nil
}
