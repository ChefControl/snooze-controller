package traefik

import (
	"bufio"
	"strings"
	"testing"
)

func TestParseOpenConnections(t *testing.T) {
	in := `# HELP traefik_open_connections How many open connections exist
traefik_open_connections{entrypoint="snooze",protocol="TCP"} 2
traefik_open_connections{entrypoint="web",protocol="TCP"} 5
traefik_open_connections{entrypoint="snooze",protocol="UDP"} 1
`
	n, err := parseOpenConnections(bufio.NewScanner(strings.NewReader(in)), "snooze")
	if err != nil || n != 3 {
		t.Fatalf("got %d, %v; want 3", n, err)
	}
	n, err = parseOpenConnections(bufio.NewScanner(strings.NewReader("")), "snooze")
	if err != nil || n != 0 {
		t.Fatalf("empty: got %d, %v", n, err)
	}
}
