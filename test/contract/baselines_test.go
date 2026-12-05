//go:build contract

package contract

import (
	"archive/tar"
	"bytes"
	"encoding/json"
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

// neighbour is a deployable whose contracts Notifications reads, by its name in the manifest.
type neighbour string

// The neighbours whose contracts Notifications reads.
const (
	identity           neighbour = "identity"
	organizationAccess neighbour = "organization-access"
)

// path is where the parent repository mounts the neighbour's repository.
func (n neighbour) path() string {
	return "services/" + string(n)
}

// baselines are the versions of the shared contracts against which Notifications checks what it
// reads of neighbour, whose version it stays compatible with (ADR 0032, ADR 0057): the contracts
// module that go.mod requires, from which the clients and the event types under gen/ are
// generated; the contracts as they are in contracts/; the contracts that the neighbour's previous
// released version requires; and those that its version in the latest product version requires. A
// baseline that does not exist yet is left out, and the test says so.
func baselines(t *testing.T, neighbour neighbour) []baseline {
	t.Helper()
	all := []baseline{required(t), current(t)}
	if previous, found := previousRelease(t, neighbour); found {
		all = append(all, previous)
	}
	if product, found := latestProductVersion(t, neighbour); found {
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

// release is the form of a released version: of a neighbour's version tag, and of the version of
// the shared contracts that the neighbour's go.mod requires.
var release = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+$`)

// previousRelease is the baseline of the contracts that the neighbour's previous released version
// requires: the version of its highest version tag at or before the revision that the parent
// repository records for it. That release runs until the neighbour releases again (ADR 0032).
func previousRelease(t *testing.T, n neighbour) (baseline, bool) {
	t.Helper()
	dir := filepath.Join(parent, n.path())
	if shallow := git(t, dir, "rev-parse", "--is-shallow-repository"); shallow == "true" {
		t.Fatalf("%s is a shallow clone: its history and its tags are needed to find its previous release", n)
	}
	pointer := git(t, parent, "rev-parse", "HEAD:"+n.path())
	tags := git(t, dir, "for-each-ref", "--sort=-version:refname", "--format=%(refname:short)", "--merged", pointer, "refs/tags/v*")
	for _, tag := range strings.Fields(tags) {
		if release.MatchString(tag) {
			version := contractsRequiredBy(t, n, tag)
			name := "the contracts that " + string(n) + "'s previous released version, " + tag + ", requires, " + version
			return archived(t, name, filepath.Join(parent, "contracts"), version), true
		}
	}
	t.Logf("%s has no released version at or before the revision that the parent repository records, so that baseline is left out", n)
	return baseline{}, false
}

// latestProductVersion is the baseline of the contracts that the neighbour's version in the latest
// product version requires: the version that the version manifest of the newest tag product/… of
// the parent repository names for the neighbour (ADR 0057).
func latestProductVersion(t *testing.T, n neighbour) (baseline, bool) {
	t.Helper()
	if shallow := git(t, parent, "rev-parse", "--is-shallow-repository"); shallow == "true" {
		t.Fatal("the parent repository is a shallow clone: its tags are needed to find the latest product version")
	}
	products := strings.Fields(git(t, parent, "for-each-ref", "--sort=-version:refname", "--format=%(refname:short)", "refs/tags/product/*"))
	if len(products) == 0 {
		t.Log("the parent repository has no product version yet, so that baseline is left out")
		return baseline{}, false
	}
	tag, err := versionOf([]byte(git(t, parent, "show", products[0]+":version-manifest.yaml")), n)
	if err != nil {
		t.Fatalf("the version manifest of %s: %v", products[0], err)
	}
	if tag == "" {
		t.Logf("the version manifest of %s names no version of %s, so that baseline is left out", products[0], n)
		return baseline{}, false
	}
	version := contractsRequiredBy(t, n, tag)
	name := "the contracts that " + string(n) + "'s version in the latest product version, " + products[0] + ", " + tag + ", requires, " + version
	return archived(t, name, filepath.Join(parent, "contracts"), version), true
}

// versionOf returns the version of the neighbour that a version manifest names, as a version tag of
// the neighbour's repository, or "" when it names none yet.
func versionOf(manifest []byte, n neighbour) (string, error) {
	var named struct {
		Deployables map[string]struct {
			Version string `yaml:"version"`
		} `yaml:"deployables"`
	}
	if err := yaml.Unmarshal(manifest, &named); err != nil {
		return "", err
	}
	version := named.Deployables[string(n)].Version
	if version == "" {
		return "", nil
	}
	return "v" + strings.TrimPrefix(version, "v"), nil
}

// contractsRequiredBy is the version of the contracts module that the neighbour's go.mod requires
// at its version tag: the contracts that it was built with, whose contract it serves and whose
// event schemas it publishes. A released version requires a released version of the contracts.
func contractsRequiredBy(t *testing.T, n neighbour, tag string) string {
	t.Helper()
	goMod := filepath.Join(t.TempDir(), "go.mod")
	if err := os.WriteFile(goMod, []byte(git(t, filepath.Join(parent, n.path()), "show", tag+":go.mod")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	command := exec.Command("go", "mod", "edit", "-json", goMod)
	var failure bytes.Buffer
	command.Stderr = &failure
	output, err := command.Output()
	if err != nil {
		t.Fatalf("go mod edit -json of %s's go.mod at %s: %v\n%s", n, tag, err, failure.String())
	}
	var parsed struct {
		Require []struct{ Path, Version string }
		Replace []struct{ Old struct{ Path string } }
	}
	if err := json.Unmarshal(output, &parsed); err != nil {
		t.Fatal(err)
	}
	for _, replace := range parsed.Replace {
		if replace.Old.Path == contractsModule {
			t.Fatalf("%s at %s replaces %s, so the contracts that it was built with are unknown", n, tag, contractsModule)
		}
	}
	for _, require := range parsed.Require {
		if require.Path != contractsModule {
			continue
		}
		if !release.MatchString(require.Version) {
			t.Fatalf("%s at %s requires %s %s, which is no released version of the contracts", n, tag, contractsModule, require.Version)
		}
		return require.Version
	}
	t.Fatalf("%s at %s does not require %s", n, tag, contractsModule)
	return ""
}

// archived is the baseline name of the contracts in dir at tag: their openapi/ and events/ trees,
// written into a temporary directory.
func archived(t *testing.T, name, dir, tag string) baseline {
	t.Helper()
	if shallow := git(t, dir, "rev-parse", "--is-shallow-repository"); shallow == "true" {
		t.Fatalf("%s is a shallow clone: its tags are needed to read the contracts at %s", dir, tag)
	}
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
