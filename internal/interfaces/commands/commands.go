// Package commands is Notifications' interface layer for its operator commands, subcommands of its
// image (spec, "Interfaces"): it reads each command line, asks the ledger, and prints the answer.
// show and list only read, and print no address and no variable (story 23). recover is the one that
// writes, with its audit.
package commands

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/ancyloce/contelys-cloud-notifications/internal/application/support"
	"github.com/ancyloce/contelys-cloud-notifications/internal/domain/notifications"
)

// The names of the operator commands, which their command lines and audits give.
const (
	showName    = "show"
	listName    = "list"
	recoverName = support.RecoverCommand
)

// Names are the operator commands.
var Names = []string{showName, listName, recoverName}

// Command is one operator command, read from its command line.
type Command interface {
	// Run carries the command out against the ledger and prints its answer to out. It returns the
	// process's exit code: 0 once it answered, and 1 when the ledger holds no such notification or
	// cannot answer or write.
	Run(ctx context.Context, ledger support.Ledger, out io.Writer) int
}

// Parse reads the command line args of the operator command name, and returns the configuration
// file that it names and the command. It refuses a command line that it cannot use, and writes the
// reason and the usage to out.
func Parse(name string, args []string, out io.Writer) (configPath string, c Command, err error) {
	flags := flag.NewFlagSet("notifications "+name, flag.ContinueOnError)
	flags.SetOutput(out)
	path := flags.String("config", "", "the configuration file that Ansible renders")
	var read func(positional []string) (Command, error)
	switch name {
	case showName:
		flags.Usage = usage(flags, "notifications show -config <file> <notification id> | -event <producer>/<event id>")
		event := flags.String("event", "", "the notification's event, as <producer>/<event id>")
		read = func(positional []string) (Command, error) { return readShow(positional, *event) }
	case listName:
		flags.Usage = usage(flags, "notifications list -config <file> -recipient <principal or invitation id>")
		recipient := flags.String("recipient", "", "the identifier of the recipient: a principal or an invitation")
		read = func(positional []string) (Command, error) { return readList(positional, *recipient) }
	case recoverName:
		flags.Usage = usage(flags, "notifications recover -config <file> -operator <name> -reason <text>")
		operator := flags.String("operator", "", "the operator's name, which the audit records")
		reason := flags.String("reason", "", "why the operator recovers, which the audit records")
		read = func(positional []string) (Command, error) { return readRecover(positional, *operator, *reason) }
	default:
		return "", nil, fmt.Errorf("no operator command %q", name)
	}
	positional, err := interspersed(flags, args)
	if err != nil {
		return "", nil, err
	}
	if *path == "" {
		err = errors.New("-config is required")
	} else {
		c, err = read(positional)
	}
	if err != nil {
		fmt.Fprintf(out, "notifications %s: %v\n", name, err)
		flags.Usage()
		return "", nil, err
	}
	return *path, c, nil
}

// interspersed reads the flags of args wherever they stand before a --, so that -config may follow
// the arguments, as in notifications show <notification id> -config <file>: Go's flag package
// stops at the first argument that is not a flag. It returns the other arguments in order, and
// every argument after the -- as one of them.
func interspersed(flags *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		if err := flags.Parse(args); err != nil {
			return nil, err
		}
		rest := flags.Args()
		if read := len(args) - len(rest); len(rest) == 0 || read > 0 && args[read-1] == "--" {
			return append(positional, rest...), nil
		}
		positional = append(positional, rest[0])
		args = rest[1:]
	}
}

// usage prints the command line of a command and its flags.
func usage(flags *flag.FlagSet, line string) func() {
	return func() {
		fmt.Fprintln(flags.Output(), "usage:", line)
		flags.PrintDefaults()
	}
}

// show is notifications show: a notification by its identifier, or by its producer and event
// identifier.
type show struct {
	id, producer, eventID string
}

func readShow(args []string, event string) (Command, error) {
	switch {
	case event != "" && len(args) == 0:
		producer, eventID, err := support.ParseEvent(event)
		return show{producer: producer, eventID: eventID}, err
	case event == "" && len(args) == 1:
		if !notifications.IsID(args[0]) {
			return nil, fmt.Errorf("%q is not a notification identifier", args[0])
		}
		return show{id: args[0]}, nil
	default:
		return nil, errors.New("give a notification identifier or -event, and nothing else")
	}
}

// Run prints the notification, its notification deliveries with their states, and their send
// attempts.
func (c show) Run(ctx context.Context, ledger support.Ledger, out io.Writer) int {
	var n support.Notification
	var err error
	if c.id != "" {
		n, err = support.Show(ctx, ledger, c.id)
	} else {
		n, err = support.ShowEvent(ctx, ledger, c.producer, c.eventID)
	}
	if err != nil {
		fmt.Fprintln(out, "notifications show:", err)
		return 1
	}
	printNotification(out, n)
	return 0
}

// printNotification prints the notification as indented lines of "name: value", one level for
// each notification delivery and one more for each send attempt. A time or a value that the ledger
// does not hold prints as "-".
func printNotification(out io.Writer, n support.Notification) {
	line(out, 0, "notification "+n.ID)
	field(out, 1, "event", n.Producer+"/"+n.EventID)
	field(out, 1, "event type", n.EventType)
	field(out, 1, "template", fmt.Sprintf("%s version %d locale %s", n.Template.Key, n.Template.Version, n.Template.Locale))
	field(out, 1, "accepted at", stamp(n.AcceptedAt))
	field(out, 1, "variables", held(n.VariablesHeld))
	for _, d := range n.NotificationDeliveries {
		line(out, 1, "notification delivery "+d.ID)
		field(out, 2, "recipient", string(d.Recipient.Kind)+" "+d.Recipient.ID)
		field(out, 2, "channel", d.Channel)
		field(out, 2, "state", string(d.State))
		field(out, 2, "next attempt at", stamp(d.NextAttemptAt))
		field(out, 2, "expires at", stamp(d.ExpiresAt))
		field(out, 2, "final at", stamp(d.FinalAt))
		field(out, 2, "address", held(d.AddressHeld))
		for _, a := range d.SendAttempts {
			line(out, 2, fmt.Sprintf("send attempt %d", a.Number))
			field(out, 3, "started at", stamp(a.StartedAt))
			field(out, 3, "ended at", stamp(a.EndedAt))
			field(out, 3, "outcome", orNone(string(a.Outcome)))
			field(out, 3, "smtp phase", orNone(string(a.Phase)))
			field(out, 3, "reply code", orNone(code(a.ReplyCode)))
			field(out, 3, "message id", orNone(a.MessageID))
			field(out, 3, "reply text", held(a.ReplyTextHeld))
		}
	}
}

// list is notifications list: the notifications of a recipient.
type list struct {
	recipient string
}

func readList(args []string, recipient string) (Command, error) {
	if recipient == "" || len(args) > 0 {
		return nil, errors.New("give -recipient, and nothing else")
	}
	return list{recipient: recipient}, nil
}

// Run prints one line for each notification delivery of the recipient, newest notification first.
func (c list) Run(ctx context.Context, ledger support.Ledger, out io.Writer) int {
	listed, err := support.List(ctx, ledger, c.recipient)
	if err != nil {
		fmt.Fprintln(out, "notifications list:", err)
		return 1
	}
	if len(listed) == 0 {
		fmt.Fprintf(out, "notifications list: no notification for the recipient %s\n", c.recipient)
		return 0
	}
	table := tabwriter.NewWriter(out, 0, 0, 3, ' ', 0)
	fmt.Fprintln(table, "ACCEPTED AT\tNOTIFICATION\tNOTIFICATION DELIVERY\tSTATE\tTEMPLATE")
	for _, l := range listed {
		fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\n", stamp(l.AcceptedAt), l.Notification, l.NotificationDelivery, l.State, l.TemplateKey)
	}
	if err := table.Flush(); err != nil {
		return 1
	}
	return 0
}

// recovery is notifications recover, which an operator runs after a point-in-time restore, while
// sending is paused, before sending resumes (the procedure of issue 55 of the phase 1 platform).
type recovery struct {
	operator, reason string
}

func readRecover(args []string, operator, reason string) (Command, error) {
	if operator == "" || reason == "" || len(args) > 0 {
		return nil, errors.New("give -operator and -reason, and nothing else")
	}
	return recovery{operator: operator, reason: reason}, nil
}

// Run recovers the ledger with the audit, and prints each notification delivery that it recorded,
// with the state that the ledger showed before, and the audit.
func (c recovery) Run(ctx context.Context, ledger support.Ledger, out io.Writer) int {
	recorded, audit, err := support.Recover(ctx, ledger, c.operator, c.reason)
	if err != nil {
		fmt.Fprintln(out, "notifications recover: nothing was recorded:", err)
		return 1
	}
	for _, r := range recorded.Recovered {
		fmt.Fprintf(out, "notification delivery %s: %s, recorded %s\n", r.NotificationDelivery, r.Was, r.Now)
	}
	fmt.Fprintf(out, "notification deliveries recorded: %d\n", len(recorded.Recovered))
	field(out, 0, "audit", fmt.Sprintf("%d at %s by %s: %s", recorded.AuditID, stamp(audit.At), audit.Operator, audit.Reason))
	return 0
}

// line prints one line at the indentation level, two spaces for each.
func line(out io.Writer, level int, text string) {
	fmt.Fprintf(out, "%s%s\n", strings.Repeat("  ", level), text)
}

// field prints one "name: value" line at the indentation level.
func field(out io.Writer, level int, name, value string) {
	line(out, level, name+": "+value)
}

// stamp prints a time in UTC to the millisecond, or "-" for none.
func stamp(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format("2006-01-02T15:04:05.000Z07:00")
}

func held(held bool) string {
	if held {
		return "held"
	}
	return "not held"
}

func code(c int) string {
	if c == 0 {
		return ""
	}
	return fmt.Sprint(c)
}

func orNone(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
