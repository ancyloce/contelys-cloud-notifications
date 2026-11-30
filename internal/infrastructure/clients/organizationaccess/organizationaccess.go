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
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/clients/organizationaccess/gen"
)

// Slug is Organization Access's slug, under which the internal listener routes its operations and
// for which Identity issues the workload tokens of the lookup.
const Slug = "organization-access"

// CallTimeout bounds each call to Organization Access.
const CallTimeout = 5 * time.Second

// Client calls Organization Access through Edge's internal listener.
type Client struct {
	api *gen.ClientWithResponses
}

// New returns a client of Organization Access behind the internal listener at internalURL. The
// transport presents a workload token for Organization Access.
func New(internalURL string, transport http.RoundTripper) (*Client, error) {
	api, err := gen.NewClientWithResponses(strings.TrimSuffix(internalURL, "/")+"/"+Slug,
		gen.WithHTTPClient(&http.Client{Transport: transport, Timeout: CallTimeout}))
	if err != nil {
		return nil, fmt.Errorf("organizationaccess: %w", err)
	}
	return &Client{api: api}, nil
}

// LookUp asks lookUpInvitation for the invitation. A 404 with the code not_found answers
// notifications.ErrUnknownRecipient. A 401 gets a new workload token, because the transport drops
// the one it presented, and one more call. Every other answer cannot be answered, and its error
// names the status and the code, never the address.
func (c *Client) LookUp(ctx context.Context, invitation string) (notifications.InvitationLookup, error) {
	for call := 1; ; call++ {
		answer, err := c.api.LookUpInvitationWithResponse(ctx, invitation)
		if err != nil {
			return notifications.InvitationLookup{}, fmt.Errorf("organizationaccess: lookUpInvitation: %w", err)
		}
		switch status := answer.StatusCode(); {
		case status == http.StatusOK:
			return described(answer.JSON200)
		case status == http.StatusNotFound && code(answer.Body) == string(gen.OrganizationAccessErrorCodeNotFound):
			return notifications.InvitationLookup{}, notifications.ErrUnknownRecipient
		case status == http.StatusUnauthorized && call == 1:
			continue
		default:
			return notifications.InvitationLookup{}, fmt.Errorf("organizationaccess: lookUpInvitation answered %d %s", status, code(answer.Body))
		}
	}
}

// described is the lookup of a 200 answer, which the contract describes with all four fields. The
// role is only shown, so a role that the contract adds later is read as any other one, as long as it
// holds no control character.
func described(body *gen.InvitationLookup) (notifications.InvitationLookup, error) {
	if body == nil || body.Address == "" || !displayable(string(body.Role)) || !displayable(body.OrganizationName) ||
		utf8.RuneCountInString(body.OrganizationName) > 255 {
		return notifications.InvitationLookup{}, errors.New("organizationaccess: lookUpInvitation answered a body that its contract does not describe")
	}
	return notifications.InvitationLookup{
		Address: string(body.Address), Valid: body.Valid, OrganizationName: body.OrganizationName, Role: string(body.Role),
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

// code is the code of a problem body, or "-" when the body holds none.
func code(body []byte) string {
	var problem struct {
		Code string `json:"code"`
	}
	if json.Unmarshal(body, &problem) != nil || problem.Code == "" {
		return "-"
	}
	return problem.Code
}
