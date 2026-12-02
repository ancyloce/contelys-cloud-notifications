// Package organizationaccess is the scenarios' fake of Organization Access, on the server interface
// generated from its contract into gen/ (Notifications ADR 0002). It answers the invitation lookup
// from the invitations a scenario gives it, answers 404 not_found for every other invitation, and
// records each request. A scenario can make it fail a lookup, and hold lookups until several wait.
package organizationaccess

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/ancyloce/contelys-cloud-notifications/test/scenario/organizationaccess/gen"
)

// gatherWithin is how long a gathered lookup waits for the others before it is answered anyway.
const gatherWithin = time.Minute

// Request is one request that the fake received.
type Request struct {
	Method, Path string
	// Authorization is the request's Authorization header, which carries the workload token.
	Authorization string
}

// Failure is an answer that makes a lookup fail: a problem body with Status and Code, or none when
// WithoutProblemBody is set. A non-zero Delay holds the request before answering.
type Failure struct {
	Status             int
	Code               string
	Delay              time.Duration
	WithoutProblemBody bool
}

// gathering holds the lookups of one invitation until count of them wait.
type gathering struct {
	count, waiting int
	released       chan struct{}
}

// Fake is a fake Organization Access.
type Fake struct {
	mu          sync.Mutex
	requests    []Request
	invitations map[string]gen.InvitationLookup
	failures    map[string]Failure
	once        map[string]Failure
	gatherings  map[string]*gathering
}

// New returns a fake that knows no invitation.
func New() *Fake {
	return &Fake{
		invitations: map[string]gen.InvitationLookup{}, failures: map[string]Failure{}, once: map[string]Failure{},
		gatherings: map[string]*gathering{},
	}
}

// Handler serves the fake's operations at the paths of Organization Access's contract.
func (f *Fake) Handler() http.Handler {
	return gen.Handler(f)
}

// Know makes the fake answer a lookup of the invitation with lookup.
func (f *Fake) Know(invitation string, lookup gen.InvitationLookup) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.invitations[invitation] = lookup
}

// Fail makes every lookup of the invitation fail as failure says, until Recover.
func (f *Fake) Fail(invitation string, failure Failure) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures[invitation] = failure
}

// FailOnce makes the next lookup of the invitation fail as failure says.
func (f *Fake) FailOnce(invitation string, failure Failure) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.once[invitation] = failure
}

// Recover makes the lookups of the invitation answer again.
func (f *Fake) Recover(invitation string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.failures, invitation)
	delete(f.once, invitation)
}

// Gather holds the next lookups of the invitation until count of them wait, and then answers them
// all at once, so that the consumers that sent them go on together.
func (f *Fake) Gather(invitation string, count int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gatherings[invitation] = &gathering{count: count, released: make(chan struct{})}
}

// Requests returns the requests received so far.
func (f *Fake) Requests() []Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Request(nil), f.requests...)
}

// LookUpInvitation answers a known invitation, and 404 not_found for any other, unless the
// scenario made it fail or gather.
func (f *Fake) LookUpInvitation(w http.ResponseWriter, r *http.Request, invitation gen.InvitationInPath) {
	f.mu.Lock()
	f.requests = append(f.requests, Request{Method: r.Method, Path: r.URL.Path, Authorization: r.Header.Get("Authorization")})
	lookup, known := f.invitations[invitation]
	failure, failing := f.failures[invitation]
	if once, ok := f.once[invitation]; ok {
		failure, failing = once, true
		delete(f.once, invitation)
	}
	g := f.gatherings[invitation]
	if g != nil {
		g.waiting++
		if g.waiting == g.count {
			close(g.released)
			delete(f.gatherings, invitation)
		}
	}
	f.mu.Unlock()
	if g != nil {
		select {
		case <-g.released:
		case <-time.After(gatherWithin):
		}
	}
	switch {
	case failing:
		time.Sleep(failure.Delay)
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(failure.Status)
		if !failure.WithoutProblemBody {
			problem(w, failure.Status, gen.OrganizationAccessErrorCode(failure.Code), "scenario failure")
		}
	case !known:
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusNotFound)
		problem(w, http.StatusNotFound, gen.OrganizationAccessErrorCodeNotFound, "Not found")
	default:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(lookup)
	}
}

func problem(w http.ResponseWriter, status int, code gen.OrganizationAccessErrorCode, title string) {
	_ = json.NewEncoder(w).Encode(gen.OrganizationAccessProblem{
		Type: "about:blank", Title: title, Status: status, Code: code, CorrelationId: "scenario", RequestId: "scenario",
	})
}
