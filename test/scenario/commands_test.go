//go:build scenario

package scenario

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// commandWithin bounds one operator command, from the start of its container to its exit.
const commandWithin = time.Minute

// command runs the operator command name of the image with args, as an operator runs it on an
// installation: a one-shot container of the same image, with the instance's configuration, against
// the scenario's database (Notifications ADR 0002, "Test seams"). It returns the exit code and what
// the command wrote.
func command(t *testing.T, s settings, name string, args ...string) (int, string) {
	t.Helper()
	ctx := context.Background()
	c, err := testcontainers.Run(ctx, image,
		network.WithNetwork(nil, env.network),
		testcontainers.WithFiles(files(t, s)...),
		testcontainers.WithCmd(append([]string{name, "-config", configDir + "/config.yaml"}, args...)...),
		testcontainers.WithWaitStrategy(wait.ForExit().WithExitTimeout(commandWithin)),
	)
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatalf("notifications %s %v: %v\n%s", name, args, err, logsOf(c))
	}
	state, err := c.State(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return state.ExitCode, logsOf(c)
}

// shown runs notifications show with args, fails the scenario unless it exits 0, and returns what
// it printed.
func shown(t *testing.T, s settings, args ...string) string {
	t.Helper()
	code, output := command(t, s, "show", args...)
	if code != 0 {
		t.Fatalf("notifications show %v exited %d:\n%s", args, code, output)
	}
	return output
}

// values returns the values of the lines of output that print name, as "name: value", in order.
func values(output, name string) []string {
	var found []string
	for _, line := range strings.Split(output, "\n") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), name+": "); ok {
			found = append(found, value)
		}
	}
	return found
}

// holdsNone fails the scenario if output holds any of the personal data: an address or a variable.
func holdsNone(t *testing.T, output string, personal ...string) {
	t.Helper()
	for _, p := range personal {
		if strings.Contains(output, p) {
			t.Errorf("the output holds %q:\n%s", p, output)
		}
	}
}
