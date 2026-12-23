package test

import (
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The two images are released together, so whatever version is set for one is used for both, unless the
// other one is pinned too.
func TestChartImages(t *testing.T) {
	pin := "sha256:" + strings.Repeat("a", 64)
	image := regexp.MustCompile(`(?m)^\s+image: (\S+)$`)
	node := regexp.MustCompile(`name: SNOOZE_NODE_IMAGE.*\n\s+value: (\S+)`)
	for _, c := range []struct {
		name             string
		set              []string
		program, machine string
	}{
		{"one tag", []string{"image.tag=1.2.3"}, "snooze-controller:1.2.3", "snooze-node:1.2.3"},
		{"two tags", []string{"image.tag=1.2.3", "nodeImage.tag=1.2.4"}, "snooze-controller:1.2.3", "snooze-node:1.2.4"},
		{"pinned", []string{"image.digest=" + pin, "nodeImage.digest=" + pin}, "snooze-controller@" + pin, "snooze-node@" + pin},
		{"only one pinned", []string{"image.digest=" + pin, "image.tag=1.2.3"}, "snooze-controller@" + pin, "snooze-node:1.2.3"},
		{"own registry", []string{"image.tag=1", "image.repository=r/c", "nodeImage.repository=r/n"}, "r/c:1", "r/n:1"},
	} {
		out, err := exec.Command("helm", "template", "snooze", chart, "--set-string", strings.Join(c.set, ",")).Output()
		check(t, err)
		programs := image.FindAllStringSubmatch(string(out), -1)
		if len(programs) != 3 || slices.ContainsFunc(programs, func(m []string) bool { return !strings.HasSuffix(m[1], c.program) }) {
			t.Errorf("%s: the programs run from %v, want %s", c.name, programs, c.program)
		}
		if m := node.FindStringSubmatch(string(out)); m == nil || !strings.HasSuffix(m[1], c.machine) {
			t.Errorf("%s: the jobs run from %v, want %s", c.name, m, c.machine)
		}
	}
}
