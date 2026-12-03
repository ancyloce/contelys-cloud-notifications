//go:build scenario

package scenario

import (
	"slices"
	"strings"
	"testing"
)

// personalData is what the email of the invitation holds that no operator command may print: the
// invited person's address and the variables that the notification froze.
func personalData(i invited) []string {
	lookup := valid(i.address)
	return []string{i.address, lookup.OrganizationName, string(lookup.Role)}
}

// shownAttempt is a send attempt as notifications show prints it.
type shownAttempt struct {
	outcome, phase, code, messageID string
}

// attemptsShown returns the send attempts that output prints, in order.
func attemptsShown(output string) []shownAttempt {
	var attempts []shownAttempt
	outcomes, phases, codes, ids := values(output, "outcome"), values(output, "smtp phase"),
		values(output, "reply code"), values(output, "message id")
	for i := range outcomes {
		if i < len(phases) && i < len(codes) && i < len(ids) {
			attempts = append(attempts, shownAttempt{outcomes[i], phases[i], codes[i], strings.Trim(ids[i], "<>")})
		}
	}
	return attempts
}

// listed runs notifications list for the recipient and returns the notification and the state of
// each notification delivery that it prints, in its order, with its output. The first line of the
// output names the columns: the time of acceptance, the notification, the notification delivery,
// its state and its template.
func listed(t *testing.T, s settings, recipient string) ([][2]string, string) {
	t.Helper()
	code, output := command(t, s, "list", "-recipient", recipient)
	if code != 0 {
		t.Fatalf("notifications list exited %d:\n%s", code, output)
	}
	var rows [][2]string
	for _, line := range strings.Split(strings.TrimSpace(output), "\n")[1:] {
		fields := strings.Fields(line)
		if len(fields) != 5 {
			t.Fatalf("notifications list printed a line of %d columns, not 5: %q", len(fields), line)
		}
		rows = append(rows, [2]string{fields[1], fields[3]})
	}
	return rows, output
}

// N15: the operator commands show what became of each notification delivery: one that the mail
// server accepted, one it refused, an uncertain send, one suppressed and one expired. The output
// tells them apart, prints each send attempt with its SMTP phase, reply code, times and Message-ID,
// and never holds an address or a variable.
func TestTheOperatorCommandsTellEveryOutcomeApart(t *testing.T) {
	s := defaults(t)
	n, edge, expiring, expired := pausedScenario(t, s)
	expireNow(t, s, expired)
	n.waitLogged(t, "a notification delivery was settled", "notification_delivery", expired, "state", "EXPIRED")
	notifications := map[string]string{
		"EXPIRED": n.notificationWith(t, expired),
	}

	suppressed := expiring.to()
	ended := valid(suppressed.address)
	ended.Valid = false
	edge.organizationAccess.Know(suppressed.id, ended)
	issued := suppressed.issued()
	publish(t, issued)
	n.waitLogged(t, "a notification was accepted", "event_id", issued.id, "state", "SUPPRESSED")
	notifications["SUPPRESSED"] = n.notificationOf(t, issued)
	resume(t, n, s)

	accepted, refused, uncertain := expiring.to(), expiring.to(), expiring.to()
	send := func(state string, i invited) event {
		issued, notification := sent(t, n, edge, i)
		notifications[state] = notification
		return issued
	}
	send("ACCEPTED", accepted)
	refuseAtMail(t, 550)
	send("REFUSED", refused)
	acceptAtMail(t)
	env.smtpProxy.serveNext(t, smtpSession{withhold: withholdAndClose()})
	uncertainEvent := send("UNCERTAIN", uncertain)

	personal := slices.Concat(personalData(expiring), personalData(suppressed), personalData(accepted),
		personalData(refused), personalData(uncertain))
	outputs := map[string]string{}
	for state, notification := range notifications {
		output := shown(t, s, notification)
		holdsNone(t, output, personal...)
		if got := values(output, "state"); !slices.Equal(got, []string{state}) {
			t.Errorf("the %s notification delivery shows the states %v:\n%s", state, got, output)
		}
		outputs[state] = output
	}

	// Each send attempt is printed with its outcome, its SMTP phase, its reply code, its times and
	// the Message-ID of the message that it submitted.
	messageID := func(i invited) string {
		return strings.Trim(waitMessagesTo(t, i.address, 1)[0].MessageID, "<>")
	}
	for state, want := range map[string]shownAttempt{
		"ACCEPTED":  {"ACCEPTED", "end-of-data", "250", messageID(accepted)},
		"REFUSED":   {"REFUSED_PERMANENTLY", "mail", "550", ""},
		"UNCERTAIN": {"UNCERTAIN", "end-of-data", "-", messageID(uncertain)},
	} {
		output := outputs[state]
		got := attemptsShown(output)
		if len(got) != 1 {
			t.Errorf("the %s notification delivery shows %d send attempts, not one:\n%s", state, len(got), output)
			continue
		}
		if want.messageID == "" {
			// The refused message never reached Mailpit: its Message-ID is the one that the claim chose.
			want.messageID = got[0].messageID
			if want.messageID == "-" {
				t.Errorf("the refused send attempt shows no Message-ID:\n%s", output)
			}
		}
		if got[0] != want {
			t.Errorf("the %s notification delivery shows the send attempt %+v, not %+v:\n%s", state, got[0], want, output)
		}
		started, ended := values(output, "started at"), values(output, "ended at")
		if len(started) != 1 || len(ended) != 1 || slices.Contains(slices.Concat(started, ended), "-") {
			t.Errorf("the %s notification delivery's send attempt shows the start %v and the end %v, not one time each:\n%s",
				state, started, ended, output)
		}
	}
	for _, state := range []string{"SUPPRESSED", "EXPIRED"} {
		if got := attemptsShown(outputs[state]); len(got) != 0 {
			t.Errorf("the %s notification delivery shows send attempts %+v:\n%s", state, got, outputs[state])
		}
	}

	// notifications list tells the five apart too: each recipient has one notification.
	recipients := map[string]invited{"ACCEPTED": accepted, "REFUSED": refused, "UNCERTAIN": uncertain,
		"SUPPRESSED": suppressed, "EXPIRED": expiring}
	for state, recipient := range recipients {
		rows, output := listed(t, s, recipient.id)
		holdsNone(t, output, personal...)
		if want := [][2]string{{notifications[state], state}}; !slices.Equal(rows, want) {
			t.Errorf("notifications list of the %s recipient printed %v, not %v:\n%s", state, rows, want, output)
		}
	}

	// A notification is found by its event too: the producer and the event identifier.
	if byEvent := shown(t, s, "-event", organizationAccess+"/"+uncertainEvent.id); byEvent != outputs["UNCERTAIN"] {
		t.Errorf("show -event printed\n%s\nand show by identifier\n%s", byEvent, outputs["UNCERTAIN"])
	}
	// -config may precede the identifier too, as the usage prints it.
	if code, output := commandLine(t, s, slices.Concat([]string{"show"}, configFlag, []string{notifications["UNCERTAIN"]})...); code != 0 ||
		output != outputs["UNCERTAIN"] {
		t.Errorf("show -config <file> <notification id> exited %d and printed\n%s\nand show <notification id> -config <file>\n%s",
			code, output, outputs["UNCERTAIN"])
	}
	for _, args := range [][]string{{"00000000-0000-4000-8000-000000000000"}, {"-event", organizationAccess + "/absent"}} {
		if code, output := command(t, s, "show", args...); code != 1 {
			t.Errorf("show %v of no notification exited %d, not 1:\n%s", args, code, output)
		}
	}
}

// A recipient's notifications are listed newest first, with the state of each notification
// delivery, and the list holds no other recipient's notification, no address and no variable.
func TestARecipientsNotificationsAreListedNewestFirst(t *testing.T) {
	s := defaults(t)
	n, edge, invitation := sendingScenario(t, s)
	other := invitation.to()
	edge.organizationAccess.Know(other.id, valid(other.address))
	first, again, others := invitation.issued(), invitation.issued(), other.issued()
	for _, e := range []event{first, again, others} {
		publish(t, e)
		n.recorded(t, n.notificationDeliveryOf(t, e), 1)
	}

	rows, output := listed(t, s, invitation.id)
	holdsNone(t, output, personalData(invitation)...)
	var printed []string
	for _, row := range rows {
		if row[1] != "ACCEPTED" {
			t.Errorf("the list holds the notification %s in the state %s, not ACCEPTED", row[0], row[1])
		}
		printed = append(printed, row[0])
	}
	if want := []string{n.notificationOf(t, again), n.notificationOf(t, first)}; !slices.Equal(printed, want) {
		t.Errorf("notifications list printed the notifications %v, not %v newest first:\n%s", printed, want, output)
	}
}
