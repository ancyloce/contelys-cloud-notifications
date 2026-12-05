package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Redaction keeps personal data and credentials out of what Notifications lets out: its log lines
// and its spans (design, section 10). Notifications' own code gives a log line no address, no
// variable, no password and no token. Redaction is the second line of defence, for what an error
// from outside carries, such as a database's error that repeats a value: it works on the text of a
// line, so it reaches an error however deeply another error wraps it. The forms and the handling
// are Identity's (Identity's design, section 12).

// redacted stands in a log line or a span for what was removed.
const redacted = "[redacted]"

// The forms that redaction recognizes in a text. A variable has no form of its own, so it is kept
// out by the key that carries it, and by never being logged.
var (
	// userOfURL is the user information of a URL, a name and perhaps a password.
	userOfURL = regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.-]*://)[^/\s"'@]+@`)
	// queryOfURL is the query and the fragment of a URL, or of a path alone.
	queryOfURL = regexp.MustCompile(`((?:[A-Za-z][A-Za-z0-9+.-]*://|/)[^\s"'?#]*)[?#][^\s"']*`)
	// address is an address in any script, as it is or as a URL carries it, encoded once or more.
	address = regexp.MustCompile(`[\p{L}\p{N}._%+\-]+(?:@|%(?:25)*40)[\p{L}\p{N}\-]+(?:\.[\p{L}\p{N}\-]+)+`)
	// signedToken is a token in the compact form of a JSON Web Signature, as a workload token is.
	signedToken = regexp.MustCompile(`eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*`)
	// credentials are the credentials of an Authorization header, as they are or as a URL carries
	// them.
	credentials = regexp.MustCompile(`(?i)\b(Bearer|Basic)(?:\s+|%20|\+)[A-Za-z0-9._~+/=%-]+`)
)

// redact returns text without the addresses, the tokens, the credentials, and the user information
// and the queries of URLs that it holds.
func redact(text string) string {
	text = userOfURL.ReplaceAllString(text, "${1}"+redacted+"@")
	text = queryOfURL.ReplaceAllString(text, "${1}?"+redacted)
	text = credentials.ReplaceAllString(text, "${1} "+redacted)
	text = signedToken.ReplaceAllString(text, redacted)
	return address.ReplaceAllString(text, redacted)
}

// keysOfPersonalData are the keys of a log line whose value is removed whatever its form, except a
// number, a truth value, a duration or a time, which holds no text: the retention job's count of
// the variables that it deleted stays.
var keysOfPersonalData = map[string]bool{
	"address": true, "variables": true, "password": true, "token": true, "secret": true, "authorization": true,
}

// redacting is a log handler that redacts every record before the next handler writes it.
type redacting struct{ slog.Handler }

func (h redacting) Handle(ctx context.Context, record slog.Record) error {
	clean := slog.NewRecord(record.Time, record.Level, redact(record.Message), record.PC)
	record.Attrs(func(a slog.Attr) bool {
		clean.AddAttrs(redactAttr(a))
		return true
	})
	return h.Handler.Handle(ctx, clean)
}

func (h redacting) WithAttrs(attrs []slog.Attr) slog.Handler {
	clean := make([]slog.Attr, len(attrs))
	for n, a := range attrs {
		clean[n] = redactAttr(a)
	}
	return redacting{h.Handler.WithAttrs(clean)}
}

func (h redacting) WithGroup(name string) slog.Handler {
	return redacting{h.Handler.WithGroup(name)}
}

// redactAttr returns the attribute without what redaction removes: its whole value under a key of
// personal data, and otherwise the forms that redact recognizes, in a text, in an error with every
// error that it wraps, in the members of a group, and in any other value, which it takes as JSON
// writes it and treats member by member as it treats attributes.
func redactAttr(a slog.Attr) slog.Attr {
	a.Value = a.Value.Resolve()
	if keysOfPersonalData[strings.ToLower(a.Key)] && holdsText(a.Value.Kind()) {
		return slog.String(a.Key, redacted)
	}
	switch a.Value.Kind() {
	case slog.KindString:
		return slog.String(a.Key, redact(a.Value.String()))
	case slog.KindGroup:
		members := a.Value.Group()
		clean := make([]slog.Attr, len(members))
		for n, member := range members {
			clean[n] = redactAttr(member)
		}
		return slog.Attr{Key: a.Key, Value: slog.GroupValue(clean...)}
	case slog.KindAny:
		if err, ok := a.Value.Any().(error); ok {
			return slog.String(a.Key, redact(err.Error()))
		}
		written, err := json.Marshal(a.Value.Any())
		if err != nil {
			return slog.String(a.Key, redact(a.Value.String()))
		}
		decoder := json.NewDecoder(bytes.NewReader(written))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			return slog.String(a.Key, redact(string(written)))
		}
		return slog.Any(a.Key, redactJSON(value))
	}
	return a
}

// redactJSON returns a value that JSON decoded without what redaction removes: the whole value of a
// member under a key of personal data, and the forms that redact recognizes in every text.
func redactJSON(value any) any {
	switch value := value.(type) {
	case string:
		return redact(value)
	case []any:
		for n, element := range value {
			value[n] = redactJSON(element)
		}
	case map[string]any:
		for key, member := range value {
			if keysOfPersonalData[strings.ToLower(key)] && jsonHoldsText(member) {
				value[key] = redacted
			} else {
				value[key] = redactJSON(member)
			}
		}
	}
	return value
}

// holdsText reports whether a value of kind may hold text, and so personal data.
func holdsText(kind slog.Kind) bool {
	switch kind {
	case slog.KindInt64, slog.KindUint64, slog.KindFloat64, slog.KindBool, slog.KindDuration, slog.KindTime:
		return false
	}
	return true
}

// jsonHoldsText reports whether a JSON value may hold text: anything but a number, a truth value
// and null.
func jsonHoldsText(value any) bool {
	switch value.(type) {
	case json.Number, bool, nil:
		return false
	}
	return true
}

// redactedSpans is the exporter of Notifications' spans. It sends each span on without what
// redaction removes, and drops the spans while it has no destination.
type redactedSpans struct {
	mu          sync.RWMutex
	destination sdktrace.SpanExporter
}

// sendTo makes destination receive the spans from now on.
func (r *redactedSpans) sendTo(destination sdktrace.SpanExporter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.destination = destination
}

func (r *redactedSpans) current() sdktrace.SpanExporter {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.destination
}

func (r *redactedSpans) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	destination := r.current()
	if destination == nil {
		return nil
	}
	clean := make([]sdktrace.ReadOnlySpan, len(spans))
	for n, span := range spans {
		clean[n] = redactedSpan{span}
	}
	return destination.ExportSpans(ctx, clean)
}

func (r *redactedSpans) Shutdown(ctx context.Context) error {
	if destination := r.current(); destination != nil {
		return destination.Shutdown(ctx)
	}
	return nil
}

// redactedSpan is a span without what redaction removes.
type redactedSpan struct{ sdktrace.ReadOnlySpan }

func (s redactedSpan) Name() string {
	return redact(s.ReadOnlySpan.Name())
}

func (s redactedSpan) Attributes() []attribute.KeyValue {
	return redactAttributes(s.ReadOnlySpan.Attributes())
}

func (s redactedSpan) Events() []sdktrace.Event {
	events := s.ReadOnlySpan.Events()
	clean := make([]sdktrace.Event, len(events))
	for n, event := range events {
		event.Name = redact(event.Name)
		event.Attributes = redactAttributes(event.Attributes)
		clean[n] = event
	}
	return clean
}

func (s redactedSpan) Links() []sdktrace.Link {
	links := s.ReadOnlySpan.Links()
	clean := make([]sdktrace.Link, len(links))
	for n, link := range links {
		link.Attributes = redactAttributes(link.Attributes)
		clean[n] = link
	}
	return clean
}

// Status is the span's status without its description, which is an error's text and may name whom
// the error is about.
func (s redactedSpan) Status() sdktrace.Status {
	status := s.ReadOnlySpan.Status()
	status.Description = ""
	return status
}

// The attributes of OpenTelemetry's conventions that redaction treats by their key. Of a URL a span
// keeps the origin alone, because the path of a lookup names an invitation or a principal. Of an
// error a span keeps the kind alone, because its text and its stack may name whom the error is
// about.
const (
	urlFull             = attribute.Key("url.full")
	urlPath             = attribute.Key("url.path")
	urlQuery            = attribute.Key("url.query")
	exceptionMessage    = attribute.Key("exception.message")
	exceptionStacktrace = attribute.Key("exception.stacktrace")
)

func redactAttributes(attributes []attribute.KeyValue) []attribute.KeyValue {
	clean := make([]attribute.KeyValue, len(attributes))
	for n, a := range attributes {
		switch {
		case a.Key == urlFull:
			a = urlFull.String(originOf(a.Value.AsString()))
		case a.Key == urlPath, a.Key == urlQuery, a.Key == exceptionMessage, a.Key == exceptionStacktrace:
			a = a.Key.String(redacted)
		case a.Value.Type() == attribute.STRING:
			a = a.Key.String(redact(a.Value.AsString()))
		case a.Value.Type() == attribute.STRINGSLICE:
			values := a.Value.AsStringSlice()
			texts := make([]string, len(values))
			for i, value := range values {
				texts[i] = redact(value)
			}
			a = a.Key.StringSlice(texts)
		}
		clean[n] = a
	}
	return clean
}

// originOf is the scheme and the host of the URL address, without its path and its query.
func originOf(address string) string {
	parsed, err := url.Parse(address)
	if err != nil || parsed.Host == "" {
		return redacted
	}
	return parsed.Scheme + "://" + parsed.Host
}
