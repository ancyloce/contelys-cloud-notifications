// Package templates loads the notification templates that the image embeds, computes their digests
// and renders a notification as it was frozen (Notifications ADR 0001, spec "Templates"). A
// template version is a directory files/<key>/<version>/<locale>/ with a subject, a plain-text
// body, an HTML body and its metadata. A shipped version's files never change: a change is a new
// version, and digests.txt holds the digest of every shipped version, which a test compares.
package templates

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	htmltemplate "html/template"
	"io/fs"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	texttemplate "text/template"
	"time"

	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
)

//go:embed files
var embedded embed.FS

// Invitation is the key of the template of an InvitationIssued.
const Invitation = "organization.invitation"

// Locale is the one locale of phase 1, in which every template ships.
const Locale = "en"

// The files of a template version and locale.
const (
	subjectFile  = "subject.txt"
	textFile     = "body.txt"
	htmlFile     = "body.html"
	metadataFile = "metadata.json"
	// linkVariable names the link that the renderer gives every template, so no template variable
	// may take its name, and recipientPlaceholder is where the metadata's link takes the
	// recipient's identifier.
	linkVariable         = "link"
	recipientPlaceholder = "{recipient}"
)

// RefusalReason is a bounded reason for a render refusal, safe to use as a metric label.
type RefusalReason string

const (
	RefusalMissingVersion  RefusalReason = "missing-version"
	RefusalDigestMismatch  RefusalReason = "digest-mismatch"
	RefusalUnknownVariable RefusalReason = "unknown-variable"
	RefusalMissingVariable RefusalReason = "missing-variable"
	RefusalSubjectLine     RefusalReason = "subject-line-break"
)

type refusal struct {
	reason RefusalReason
	detail string
}

// Error names the reason of the refused render, never a variable.
func (e refusal) Error() string { return "templates: the render is refused: " + e.detail }

// Reason returns the stable reason of a refused render, or an empty string for another error.
func Reason(err error) RefusalReason {
	var refused refusal
	if errors.As(err, &refused) {
		return refused.reason
	}
	return ""
}

func refuse(reason RefusalReason, format string, args ...any) error {
	return refusal{reason: reason, detail: fmt.Sprintf(format, args...)}
}

// Template is one loaded version and locale of a template.
type Template struct {
	ref notifications.Template
	// variables are the names that the metadata lists, link is the path under links.base to
	// which the template links, and expiry how long a notification delivery may wait to be sent.
	variables []string
	link      string
	expiry    time.Duration
	subject   *texttemplate.Template
	text      *texttemplate.Template
	html      *htmltemplate.Template
}

// Ref is what a notification freezes of the template: its key, version, locale and digest.
func (t *Template) Ref() notifications.Template { return t.ref }

// Expiry is how long after its acceptance a notification delivery of the template may be sent.
func (t *Template) Expiry() time.Duration { return t.expiry }

// metadata is a template version's metadata.json.
type metadata struct {
	Variables []string `json:"variables"`
	Expiry    string   `json:"expiry"`
	Link      string   `json:"link"`
}

// version is a template version and locale without its digest.
type version struct {
	key     string
	version int
	locale  string
}

// Catalogue is every template version that the image embeds.
type Catalogue struct {
	templates map[version]*Template
}

// Load reads and parses every embedded template version and computes its digest.
func Load() (*Catalogue, error) {
	return load(embedded)
}

func load(files fs.FS) (*Catalogue, error) {
	c := &Catalogue{templates: map[version]*Template{}}
	directories, err := fs.Glob(files, "files/*/*/*")
	if err != nil {
		return nil, err
	}
	for _, dir := range directories {
		parts := strings.Split(dir, "/")
		number, err := strconv.Atoi(parts[2])
		if err != nil || number < 1 {
			return nil, fmt.Errorf("templates: %s: the version is not a positive number", dir)
		}
		v := version{key: parts[1], version: number, locale: parts[3]}
		t, err := parse(files, dir, v)
		if err != nil {
			return nil, fmt.Errorf("templates: %s: %w", dir, err)
		}
		c.templates[v] = t
	}
	if len(c.templates) == 0 {
		return nil, errors.New("templates: the image embeds no template")
	}
	return c, nil
}

// parse reads the files of one template version and locale.
func parse(files fs.FS, dir string, v version) (*Template, error) {
	read := func(name string) ([]byte, error) { return fs.ReadFile(files, path.Join(dir, name)) }
	entries, err := fs.ReadDir(files, dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{htmlFile, textFile, metadataFile, subjectFile}) {
		return nil, fmt.Errorf("holds %v instead of %s, %s, %s and %s", names, subjectFile, textFile, htmlFile, metadataFile)
	}
	digest := sha256.New()
	content := map[string][]byte{}
	for _, name := range names {
		data, err := read(name)
		if err != nil {
			return nil, err
		}
		content[name] = data
		fmt.Fprintf(digest, "%s %d\n", name, len(data))
		digest.Write(data)
	}

	var m metadata
	decoder := json.NewDecoder(bytes.NewReader(content[metadataFile]))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&m); err != nil {
		return nil, fmt.Errorf("%s: %w", metadataFile, err)
	}
	expiry, err := time.ParseDuration(m.Expiry)
	if err != nil || expiry <= 0 {
		return nil, fmt.Errorf("%s: the expiry is not a positive duration", metadataFile)
	}
	if !strings.HasPrefix(m.Link, "/") {
		return nil, fmt.Errorf("%s: the link is not a path under links.base", metadataFile)
	}
	if slices.Contains(m.Variables, linkVariable) {
		return nil, fmt.Errorf("%s: a variable takes the name %q of the link", metadataFile, linkVariable)
	}

	t := &Template{
		ref: notifications.Template{
			Key: v.key, Version: v.version, Locale: v.locale, Digest: "sha256:" + hex.EncodeToString(digest.Sum(nil)),
		},
		variables: m.Variables, link: m.Link, expiry: expiry,
	}
	// A text file ends with a line break, which is no part of the subject.
	subject := strings.TrimSuffix(string(content[subjectFile]), "\n")
	if t.subject, err = texttemplate.New(subjectFile).Option("missingkey=error").Parse(subject); err != nil {
		return nil, err
	}
	if t.text, err = texttemplate.New(textFile).Option("missingkey=error").Parse(string(content[textFile])); err != nil {
		return nil, err
	}
	if t.html, err = htmltemplate.New(htmlFile).Option("missingkey=error").Parse(string(content[htmlFile])); err != nil {
		return nil, err
	}
	return t, nil
}

// Latest is the newest version of the template key in Locale, which a new notification freezes.
func (c *Catalogue) Latest(key string) (*Template, error) {
	var latest *Template
	for v, t := range c.templates {
		if v.key == key && v.locale == Locale && (latest == nil || v.version > latest.ref.Version) {
			latest = t
		}
	}
	if latest == nil {
		return nil, fmt.Errorf("templates: the image has no template %s in %s", key, Locale)
	}
	return latest, nil
}

// Digests are the digests of every embedded version and locale, as digests.txt lists them: by
// "<key> <version> <locale>".
func (c *Catalogue) Digests() map[string]string {
	digests := make(map[string]string, len(c.templates))
	for v, t := range c.templates {
		digests[fmt.Sprintf("%s %d %s", v.key, v.version, v.locale)] = t.ref.Digest
	}
	return digests
}

// Message is a rendered email.
type Message struct {
	Subject, Text, HTML string
}

// Render renders the template version that frozen names, with the frozen variables and a link
// under linksBase for the recipient. It is refused, with an error for which Reason answers why,
// when the image lacks that version, when its digest differs from the frozen one, when a variable
// is not one that the metadata lists or one is missing, or when the subject would hold a line
// break.
func (c *Catalogue) Render(frozen notifications.Template, variables map[string]string, recipient, linksBase string) (Message, error) {
	t, ok := c.templates[version{key: frozen.Key, version: frozen.Version, locale: frozen.Locale}]
	if !ok {
		return Message{}, refuse(RefusalMissingVersion, "the image has no version %d of %s in %s", frozen.Version, frozen.Key, frozen.Locale)
	}
	if t.ref.Digest != frozen.Digest {
		return Message{}, refuse(RefusalDigestMismatch, "the files of version %d of %s differ from those frozen", frozen.Version, frozen.Key)
	}
	data := make(map[string]string, len(variables)+1)
	for name, value := range variables {
		if !slices.Contains(t.variables, name) {
			return Message{}, refuse(RefusalUnknownVariable, "%s takes no variable %s", frozen.Key, name)
		}
		data[name] = value
	}
	data[linkVariable] = strings.TrimSuffix(linksBase, "/") +
		strings.ReplaceAll(t.link, recipientPlaceholder, url.PathEscape(recipient))

	var subject, text, html strings.Builder
	if err := t.subject.Execute(&subject, data); err != nil {
		return Message{}, refuse(RefusalMissingVariable, "the subject of %s: a variable is missing", frozen.Key)
	}
	if strings.ContainsAny(subject.String(), "\r\n") {
		return Message{}, refuse(RefusalSubjectLine, "the subject of %s would hold a line break", frozen.Key)
	}
	if err := t.text.Execute(&text, data); err != nil {
		return Message{}, refuse(RefusalMissingVariable, "the plain text of %s: a variable is missing", frozen.Key)
	}
	if err := t.html.Execute(&html, data); err != nil {
		return Message{}, refuse(RefusalMissingVariable, "the HTML of %s: a variable is missing", frozen.Key)
	}
	return Message{Subject: subject.String(), Text: text.String(), HTML: html.String()}, nil
}
