// Package organizationaccess is Notifications' client of Organization Access, generated from its
// contract into gen/: the invitation lookup, lookUpInvitation, with a workload token (ADR 0053).
// Edge's internal listener addresses Organization Access by its slug, so the client's base address
// is the listener's followed by /organization-access. Answers are read by status and by the code
// of the problem body (ADR 0054).
package organizationaccess

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ancyloce/contelys-cloud-libs-service/tokens"

	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/clients/organizationaccess/gen"
)

// Slug is Organization Access's slug, under which the internal listener routes its operations and
// for which Identity issues the workload tokens of the lookup.
const Slug = "organization-access"

// CallTimeout bounds each call to Organization Access.
const CallTimeout = 5 * time.Second

// CountFailure counts a lookup that cannot be answered, by its status and the code of its problem
// body. A call that got no answer has the status 0 and the code timeout or unreachable.
type CountFailure func(ctx context.Context, status int, code string)

// Client calls Organization Access through Edge's internal listener.
type Client struct {
	api    *gen.Client
	failed CountFailure
}

// New returns a client of Organization Access behind the internal listener at internalURL. The
// transport presents a workload token for Organization Access, and failed counts the lookups that
// cannot be answered.
func New(internalURL string, transport http.RoundTripper, failed CountFailure) (*Client, error) {
	api, err := gen.NewClient(strings.TrimSuffix(internalURL, "/")+"/"+Slug,
		gen.WithHTTPClient(&http.Client{Transport: transport, Timeout: CallTimeout}))
	if err != nil {
		return nil, fmt.Errorf("organizationaccess: %w", err)
	}
	return &Client{api: api, failed: failed}, nil
}

// LookUp asks lookUpInvitation for the invitation. A 404 with the code not_found answers
// notifications.ErrUnknownRecipient. A 401 gets a new workload token, because the transport drops
// the one it presented, and one more call. Every other answer cannot be answered, and its error
// names the status and the code, never the address. An answer is read by its status first, so one
// without the problem body that its status calls for still counts by its status.
func (c *Client) LookUp(ctx context.Context, invitation string) (notifications.InvitationLookup, error) {
	for call := 1; ; call++ {
		answer, err := c.api.LookUpInvitation(ctx, invitation)
		if err != nil {
			return notifications.InvitationLookup{}, c.unanswered(ctx, err)
		}
		body, err := io.ReadAll(answer.Body)
		_ = answer.Body.Close()
		if err != nil {
			return notifications.InvitationLookup{}, c.unanswered(ctx, err)
		}
		switch status := answer.StatusCode; {
		case status == http.StatusOK:
			lookup, err := described(body)
			if err != nil {
				c.failed(ctx, status, "invalid_response")
			}
			return lookup, err
		case status == http.StatusNotFound && code(body) == string(gen.OrganizationAccessErrorCodeNotFound):
			return notifications.InvitationLookup{}, notifications.ErrUnknownRecipient
		case status == http.StatusUnauthorized && call == 1:
			continue
		default:
			problem := code(body)
			c.failed(ctx, status, problem)
			return notifications.InvitationLookup{}, fmt.Errorf("organizationaccess: lookUpInvitation answered %d %s", status, problem)
		}
	}
}

// unanswered is the error of a call that got no answer, which it counts as a timeout or as
// unreachable. A call without a workload token is counted by the token holder, and a call whose run
// ended is no failure of Organization Access. The generated client's error names the URL, which
// holds the invitation's identifier, so only its cause is kept.
func (c *Client) unanswered(ctx context.Context, err error) error {
	var call *url.Error
	if errors.As(err, &call) {
		err = call.Err
	}
	switch {
	case ctx.Err() != nil, errors.Is(err, tokens.ErrNoWorkloadToken):
	case call != nil && call.Timeout():
		c.failed(ctx, 0, "timeout")
	default:
		c.failed(ctx, 0, "unreachable")
	}
	return fmt.Errorf("organizationaccess: lookUpInvitation got no answer: %w", err)
}

// described is the lookup that the body of a 200 answer holds, which the contract describes with
// all four fields. The role is only shown, so a role that the contract adds later is read as any
// other one, as long as it holds no control character.
func described(body []byte) (notifications.InvitationLookup, error) {
	var found gen.InvitationLookup
	if json.Unmarshal(body, &found) != nil || found.Address == "" || !displayable(string(found.Role)) ||
		!displayable(found.OrganizationName) || utf8.RuneCountInString(found.OrganizationName) > 255 {
		return notifications.InvitationLookup{}, errors.New("organizationaccess: lookUpInvitation answered a body that its contract does not describe")
	}
	return notifications.InvitationLookup{
		Address: string(found.Address), Valid: found.Valid, OrganizationName: found.OrganizationName, Role: string(found.Role),
	}, nil
}

// displayable reports whether s is text that an email may show, as the contract allows for an
// organization's name: not empty, and no control character, so that none can carry a line break
// into a subject.
func displayable(s string) bool {
	if !utf8.ValidString(s) || s == "" {
		return false
	}
	for _, r := range s {
		if r <= 0x1F || (r >= 0x7F && r <= 0x9F) {
			return false
		}
	}
	return true
}

// code is the code of a problem body, or "-" when the body holds none, or none that is a short
// identifier: the code labels the signal of lookup failures, so a body cannot add labels at will.
func code(body []byte) string {
	var problem struct {
		Code string `json:"code"`
	}
	if json.Unmarshal(body, &problem) != nil || problem.Code == "" || len(problem.Code) > 64 {
		return "-"
	}
	for _, r := range problem.Code {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' && r != '-' && r != '.' {
			return "-"
		}
	}
	return problem.Code
}
