// Package organizationaccess is the scenarios' fake of Organization Access, on the server interface
// generated from its contract into gen/ (Notifications ADR 0002). It answers the invitation lookup
// from the invitations a scenario gives it, answers 404 not_found for every other invitation, and
// records each request.
package organizationaccess

import (
	"encoding/json"
	"net/http"
	"sync"

	"github.com/ancyloce/contelys-cloud-notifications/test/scenario/organizationaccess/gen"
)

// Request is one request that the fake received.
type Request struct {
	Method, Path string
	// Authorization is the request's Authorization header, which carries the workload token.
	Authorization string
}

// Fake is a fake Organization Access.
type Fake struct {
	mu          sync.Mutex
	requests    []Request
	invitations map[string]gen.InvitationLookup
}

// New returns a fake that knows no invitation.
func New() *Fake {
	return &Fake{invitations: map[string]gen.InvitationLookup{}}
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

// Requests returns the requests received so far.
func (f *Fake) Requests() []Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Request(nil), f.requests...)
}

// LookUpInvitation answers a known invitation, and 404 not_found for any other.
func (f *Fake) LookUpInvitation(w http.ResponseWriter, r *http.Request, invitation gen.InvitationInPath) {
	f.mu.Lock()
	f.requests = append(f.requests, Request{Method: r.Method, Path: r.URL.Path, Authorization: r.Header.Get("Authorization")})
	lookup, known := f.invitations[invitation]
	f.mu.Unlock()
	if !known {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(gen.OrganizationAccessProblem{
			Type: "about:blank", Title: "Not found", Status: http.StatusNotFound, Code: gen.OrganizationAccessErrorCodeNotFound,
			CorrelationId: "scenario", RequestId: "scenario",
		})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(lookup)
}
