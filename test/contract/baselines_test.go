//go:build contract

package contract

import (
	"archive/tar"
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	contracts "github.com/ancyloce/contelys-cloud-contracts"
)

// parent is the checkout of the parent repository, in which Notifications and the shared contracts
// are mounted side by side. The target contract-test runs only there (layout standard,
// "Dependencies").
const parent = "../../../.."

// contractsModule is the module of the shared contracts that go.mod requires.
const contractsModule = "github.com/ancyloce/contelys-cloud-contracts"

// baseline is one version of the shared contracts, against which Notifications checks each event
// that it reads and each call that it makes: its OpenAPI contracts in openapi, and the directory
// that holds its event schemas under events/.
type baseline struct {
	name    string
	openapi fs.FS
	dir     string
}

// baselines are the versions of the shared contracts that Notifications stays compatible with (ADR
// 0032, ADR 0057): the contracts module that go.mod requires, from which the clients and the event
// types under gen/ are generated; the contracts as they are in contracts/; the previous released
// contracts; and the contracts of the latest product version. A baseline that does not exist yet
// is left out, and the test says so.
func baselines(t *testing.T) []baseline {
	t.Helper()
	all := []baseline{required(t), current(t)}
	if previous, found := previousRelease(t); found {
		all = append(all, previous)
	}
	if product, found := latestProductVersion(t); found {
		all = append(all, product)
	}
	return all
}

// required is the baseline of the contracts module at the version that go.mod requires.
func required(t *testing.T) baseline {
	t.Helper()
	command := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", contractsModule)
	command.Dir = "../.."
	command.Env = append(os.Environ(), "GOWORK=off")
	var failure bytes.Buffer
	command.Stderr = &failure
	dir, err := command.Output()
	if err != nil {
		t.Fatalf("go list %s: %v\n%s", contractsModule, err, failure.String())
	}
	return baseline{name: "the contracts module that go.mod requires", openapi: contracts.OpenAPI, dir: strings.TrimSpace(string(dir))}
}

// current is the baseline of the contracts as they are in contracts/, with the changes that are not
// released yet.
func current(t *testing.T) baseline {
	t.Helper()
	dir, err := filepath.Abs(filepath.Join(parent, "contracts"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "events")); err != nil {
		t.Fatalf("contract-test runs only in a checkout of the parent repository, beside the shared contracts: %v", err)
	}
	return baseline{name: "the contracts as they are in contracts/", openapi: os.DirFS(dir), dir: dir}
}

// release is the form of a version tag of the shared contracts.
var release = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+$`)

// previousRelease is the baseline of the previous released contracts: the highest version tag
// before the revision in contracts/, as Identity's contract tests find it. A tag on the revision
// itself counts only while contracts/ holds changes that are not committed, because then the
// revision is the release that those changes follow.
func previousRelease(t *testing.T) (baseline, bool) {
	t.Helper()
	dir := filepath.Join(parent, "contracts")
	if shallow := git(t, dir, "rev-parse", "--is-shallow-repository"); shallow == "true" {
		t.Fatal("the contracts are a shallow clone: their history and their tags are needed to find the previous release")
	}
	arguments := []string{"for-each-ref", "--sort=-version:refname", "--format=%(refname:short)", "--merged", "HEAD"}
	if git(t, dir, "status", "--porcelain", "--", "openapi", "events") == "" {
		arguments = append(arguments, "--no-contains", "HEAD")
	}
	for _, tag := range strings.Fields(git(t, dir, append(arguments, "refs/tags/v*")...)) {
		if release.MatchString(tag) {
			return archived(t, "the previous released contracts, "+tag, dir, tag), true
		}
	}
	t.Log("no released contracts precede the revision in contracts/, so that baseline is left out")
	return baseline{}, false
}

// latestProductVersion is the baseline of the contracts in the latest product version: the version
// of the contracts that the version manifest of the newest tag product/… of the parent repository
// names (ADR 0057).
func latestProductVersion(t *testing.T) (baseline, bool) {
	t.Helper()
	if shallow := git(t, parent, "rev-parse", "--is-shallow-repository"); shallow == "true" {
		t.Fatal("the parent repository is a shallow clone: its tags are needed to find the latest product version")
	}
	tags := strings.Fields(git(t, parent, "for-each-ref", "--sort=-version:refname", "--format=%(refname:short)", "refs/tags/product/*"))
	if len(tags) == 0 {
		t.Log("the parent repository has no product version yet, so that baseline is left out")
		return baseline{}, false
	}
	tag, err := contractsOf([]byte(git(t, parent, "show", tags[0]+":version-manifest.yaml")))
	if err != nil {
		t.Fatalf("the version manifest of %s: %v", tags[0], err)
	}
	if tag == "" {
		t.Logf("the version manifest of %s names no version of the contracts, so that baseline is left out", tags[0])
		return baseline{}, false
	}
	name := "the contracts of the latest product version, " + tags[0] + ", " + tag
	return archived(t, name, filepath.Join(parent, "contracts"), tag), true
}

// contractsOf returns the version tag of the shared contracts that a version manifest names, or ""
// when it names none yet.
func contractsOf(manifest []byte) (string, error) {
	var named struct {
		Contracts string `yaml:"contracts"`
	}
	if err := yaml.Unmarshal(manifest, &named); err != nil {
		return "", err
	}
	if named.Contracts == "" {
		return "", nil
	}
	return "v" + strings.TrimPrefix(named.Contracts, "v"), nil
}

// archived is the baseline name of the contracts in dir at tag: their openapi/ and events/ trees,
// written into a temporary directory.
func archived(t *testing.T, name, dir, tag string) baseline {
	t.Helper()
	command := exec.Command("git", "-C", dir, "archive", "--format=tar", tag, "openapi", "events")
	var failure bytes.Buffer
	command.Stderr = &failure
	archive, err := command.Output()
	if err != nil {
		t.Fatalf("the contracts at %s: %v\n%s", tag, err, failure.String())
	}
	written := t.TempDir()
	reader := tar.NewReader(bytes.NewReader(archive))
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return baseline{name: name, openapi: os.DirFS(written), dir: written}
		}
		if err != nil {
			t.Fatal(err)
		}
		if !filepath.IsLocal(header.Name) {
			t.Fatalf("the contracts at %s hold the path %q", tag, header.Name)
		}
		target := filepath.Join(written, header.Name)
		switch header.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				t.Fatal(err)
			}
		case tar.TypeReg:
			content, err := io.ReadAll(reader)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(target, content, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// git runs git with arguments in dir and returns what it wrote, without the space around it.
func git(t *testing.T, dir string, arguments ...string) string {
	t.Helper()
	command := exec.Command("git", append([]string{"-C", dir}, arguments...)...)
	var failure bytes.Buffer
	command.Stderr = &failure
	output, err := command.Output()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(arguments, " "), err, failure.String())
	}
	return strings.TrimSpace(string(output))
}
