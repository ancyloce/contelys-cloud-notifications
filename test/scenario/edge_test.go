//go:build scenario

package scenario

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"net"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ancyloce/contelys-cloud-notifications/test/scenario/identity"
	"github.com/ancyloce/contelys-cloud-notifications/test/scenario/organizationaccess"
)

// internalListener stands for Edge's internal listener, through which Notifications makes every
// call: a TLS server in this process, with a certificate from the run's authority, that serves
// each fake neighbour under its slug, as /identity/internal/v1/keys and
// /organization-access/internal/v1/invitations/{invitation}.
type internalListener struct {
	server             *http.Server
	port               int
	identity           *identity.Fake
	organizationAccess *organizationaccess.Fake
	stopOnce           sync.Once
}

// startInternalListener serves a fake Identity and a fake Organization Access until the scenario
// ends.
func startInternalListener(t *testing.T) *internalListener {
	t.Helper()
	certificate, err := env.ca.Issue(hostGateway)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "0.0.0.0:0") // the container connects through the host gateway
	if err != nil {
		t.Fatal(err)
	}
	l := &internalListener{
		port: listener.Addr().(*net.TCPAddr).Port, identity: identity.New(), organizationAccess: organizationaccess.New(),
	}
	mux := http.NewServeMux()
	mux.Handle("/identity/", http.StripPrefix("/identity", l.identity.Handler()))
	mux.Handle("/organization-access/", http.StripPrefix("/organization-access", l.organizationAccess.Handler()))
	l.server = &http.Server{
		Handler:           observed(mux),
		TLSConfig:         &tls.Config{Certificates: []tls.Certificate{certificate.Pair}},
		ReadHeaderTimeout: 10 * time.Second,
	}
	go l.server.ServeTLS(listener, "", "")
	t.Cleanup(l.stop)
	return l
}

// observed serves next and learns what each answer gives Notifications that the run's sample may
// not hold (N14): an address, an organization's name, which becomes a variable, and a token.
func observed(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answer := &recordedAnswer{ResponseWriter: w}
		next.ServeHTTP(answer, r)
		var body any
		if json.Unmarshal(answer.body.Bytes(), &body) == nil {
			learnAnswer(body)
		}
	})
}

// recordedAnswer keeps the body of an answer that it writes.
type recordedAnswer struct {
	http.ResponseWriter
	body bytes.Buffer
}

func (a *recordedAnswer) Write(p []byte) (int, error) {
	a.body.Write(p)
	return a.ResponseWriter.Write(p)
}

// learnAnswer learns the members of an answer's JSON body that are personal data or a credential.
func learnAnswer(value any) {
	switch value := value.(type) {
	case []any:
		for _, element := range value {
			learnAnswer(element)
		}
	case map[string]any:
		for key, member := range value {
			text, isText := member.(string)
			switch {
			case key == "address" && isText:
				learn("address", text)
			case key == "organizationName" && isText:
				learn("variable", text)
			case key == "token" && isText:
				learn("token", text)
			default:
				learnAnswer(member)
			}
		}
	}
}

// url is where the container reaches the listener.
func (l *internalListener) url() string {
	return "https://" + hostGateway + ":" + strconv.Itoa(l.port)
}

// stop closes the listener, so that the neighbours behind it cannot be reached.
func (l *internalListener) stop() {
	l.stopOnce.Do(func() { l.server.Close() })
}
