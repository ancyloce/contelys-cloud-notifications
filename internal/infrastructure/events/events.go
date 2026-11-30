// Package events maps the consumed events to what Notifications uses of them (Notifications
// ADR 0002): from Organization Access's organization family, InvitationIssued, whose Go types buf
// generates into gen/. Fields that Notifications does not know are ignored, so an additive change
// of a schema is read without a change here.
package events

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/events/gen"
)

// InvitationIssued is the ce_type of InvitationIssued, the full name of its message.
var InvitationIssued = string(proto.MessageName(&gen.InvitationIssued{}))

// Organization reads an event of the organization family. For an InvitationIssued it returns the
// invitation's identifier and used true; every other type, including one that the family adds
// later, is not used. A value that cannot be decoded as an InvitationIssued, or that names no
// invitation, is an error.
func Organization(eventType string, value []byte) (invitation string, used bool, err error) {
	if eventType != InvitationIssued {
		return "", false, nil
	}
	var issued gen.InvitationIssued
	if err := proto.Unmarshal(value, &issued); err != nil {
		return "", true, fmt.Errorf("events: %s: %w", eventType, err)
	}
	if issued.GetInvitationId() == "" {
		return "", true, errors.New("events: the InvitationIssued names no invitation")
	}
	return issued.GetInvitationId(), true, nil
}
