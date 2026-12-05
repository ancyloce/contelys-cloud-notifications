//go:build scenario

package scenario

import (
	"strings"
	"testing"
)

// N13 at run time, a missing version, a subject with a line break and an unlisted variable: a
// notification delivery whose frozen inputs the image cannot render as they were frozen is not
// rendered. Its render is refused and counted by reason, which the signals report (ticket T17), it
// is never claimed, it stays READY until its expiry, and it ends EXPIRED. The frozen inputs are
// changed while sending is paused, as an older image could have frozen them.
func TestARenderThatDiffersFromWhatWasFrozenIsRefused(t *testing.T) {
	cases := []struct {
		reason, change string
		args           []any
	}{
		{"digest-mismatch", "UPDATE notification SET template_digest = 'sha256:changed' WHERE event_id = $1", nil},
		{"missing-version", "UPDATE notification SET template_version = 999 WHERE event_id = $1", nil},
		{"subject-line-break", "UPDATE notification SET variables = jsonb_set(variables, '{organizationName}', to_jsonb($2::text)) WHERE event_id = $1",
			[]any{"Northwind\nBcc: someone@example.test"}},
		{"unknown-variable", `UPDATE notification SET variables = variables || '{"unlisted": "value"}'::jsonb WHERE event_id = $1`, nil},
	}
	s := defaults(t).set("send.paused", true)
	n, edge, _ := sendingScenario(t, s)
	organization := newInvitation()
	notificationDeliveries := map[string]string{}
	invitations := map[string]invited{}
	for _, c := range cases {
		invitation := organization.to()
		edge.organizationAccess.Know(invitation.id, valid(invitation.address))
		issued := invitation.issued()
		publish(t, issued)
		notificationDeliveries[c.reason], invitations[c.reason] = n.notificationDeliveryOf(t, issued), invitation
		stage(t, s, c.change, append([]any{issued.id}, c.args...)...)
	}
	rewriteConfig(t, n, s.set("send.paused", false))

	for _, c := range cases {
		t.Run(c.reason, func(t *testing.T) {
			notificationDelivery := notificationDeliveries[c.reason]
			n.waitLogged(t, "a render was refused", "notification_delivery", notificationDelivery, "template", "organization.invitation", "reason", c.reason)
			n.notLogged(t, "a notification delivery was settled", "notification_delivery", notificationDelivery)
			expireNow(t, s, notificationDelivery)
			n.waitLogged(t, "a notification delivery was settled", "notification_delivery", notificationDelivery, "state", "EXPIRED")
			n.notLogged(t, "a send attempt was recorded", "notification_delivery", notificationDelivery)
			if got := len(messagesTo(t, invitations[c.reason].address)); got != 0 {
				t.Errorf("a refused render sent %d emails", got)
			}
			// The job runs again later and is refused again, so the count is at least one.
			n.waitSeries(t, rendersRefused+`{reason="`+c.reason+`",template_key="organization.invitation"}`,
				func(refused float64) bool { return refused >= 1 })
		})
	}
}

// Markup in an organization's name reaches the HTML body escaped, and every link in the email
// points under links.base.
func TestAnEmailEscapesTheOrganizationNameAndLinksUnderTheBase(t *testing.T) {
	_, edge, invitation := sendingScenario(t, defaults(t))
	lookup := valid(invitation.address)
	lookup.OrganizationName = "<Acme & Co>"
	edge.organizationAccess.Know(invitation.id, lookup)
	publish(t, invitation.issued())
	message := waitMessagesTo(t, invitation.address, 1)[0]

	if !strings.Contains(message.HTML, "&lt;Acme &amp; Co&gt;") || strings.Contains(message.HTML, "<Acme & Co>") {
		t.Errorf("the organization's name was not escaped in the HTML body: %q", message.HTML)
	}
	link := linksBase + "/invitations/" + invitation.id
	for _, body := range []string{message.Text, message.HTML} {
		if !strings.Contains(body, link) {
			t.Errorf("the email has no link %s: %q", link, body)
		}
		for _, href := range links(body) {
			if !strings.HasPrefix(href, linksBase+"/") {
				t.Errorf("the email links outside %s: %s", linksBase, href)
			}
		}
	}
}

// links returns every http or https address in body.
func links(body string) []string {
	var found []string
	for _, field := range strings.FieldsFunc(body, func(r rune) bool { return strings.ContainsRune(" \t\r\n\"'<>", r) }) {
		if strings.HasPrefix(field, "http://") || strings.HasPrefix(field, "https://") {
			found = append(found, field)
		}
	}
	return found
}

// A notification accepted before its organization is renamed is sent with the name it froze.
func TestARenamedOrganizationKeepsTheNameItFroze(t *testing.T) {
	s := defaults(t)
	n, edge, invitation, _ := pausedScenario(t, s)
	renamed := valid(invitation.address)
	renamed.OrganizationName = "Contoso after the rename"
	edge.organizationAccess.Know(invitation.id, renamed)
	resume(t, n, s)

	message := waitMessagesTo(t, invitation.address, 1)[0]
	for part, body := range map[string]string{"subject": message.Subject, "plain text": message.Text, "HTML body": message.HTML} {
		if !strings.Contains(body, "Northwind Traders") || strings.Contains(body, "Contoso") {
			t.Errorf("the %s does not hold the name frozen at acceptance: %q", part, body)
		}
	}
}
