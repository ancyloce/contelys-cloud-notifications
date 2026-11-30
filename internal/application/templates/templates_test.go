package templates

import (
	"bufio"
	"os"
	"strings"
	"testing"
)

// The files of a shipped template version never change: a change is a new version (Notifications
// ADR 0001). Every embedded version has the digest that digests.txt committed for it, and every
// committed version is still embedded, because a notification delivery still waiting may name it.
func TestEveryShippedVersionKeepsItsCommittedDigest(t *testing.T) {
	catalogue, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	committed := committedDigests(t)
	embedded := catalogue.Digests()
	for version, digest := range embedded {
		want, ok := committed[version]
		switch {
		case !ok:
			t.Errorf("%s is embedded but not in digests.txt: add its digest %s", version, digest)
		case want != digest:
			t.Errorf("the files of %s changed: its digest is %s, not %s. A shipped version never changes; add a new version", version, digest, want)
		}
	}
	for version := range committed {
		if _, ok := embedded[version]; !ok {
			t.Errorf("%s is in digests.txt but no longer embedded", version)
		}
	}
}

// committedDigests reads digests.txt: one line "<key> <version> <locale> <digest>" for each
// shipped version and locale, and comments that start with #.
func committedDigests(t *testing.T) map[string]string {
	t.Helper()
	file, err := os.Open("digests.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	digests := map[string]string{}
	lines := bufio.NewScanner(file)
	for lines.Scan() {
		line := strings.TrimSpace(lines.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 4 {
			t.Fatalf("digests.txt: %q is not <key> <version> <locale> <digest>", line)
		}
		digests[strings.Join(fields[:3], " ")] = fields[3]
	}
	if err := lines.Err(); err != nil {
		t.Fatal(err)
	}
	return digests
}
