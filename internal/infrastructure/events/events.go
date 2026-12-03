// Package events maps the consumed events to what Notifications uses of them (Notifications
// ADR 0002): from Organization Access's organization family, InvitationIssued, and from Identity's
// principal family, PrincipalErased, whose Go types buf generates into gen/. Fields that
// Notifications does not know are ignored, so an additive change of a schema is read without a
// change here.
package events

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/events/gen"
)

// InvitationIssued and PrincipalErased are the ce_types of the events that Notifications uses, the
// full names of their messages.
var (
	InvitationIssued = string(proto.MessageName(&gen.InvitationIssued{}))
	PrincipalErased  = string(proto.MessageName(&gen.PrincipalErased{}))
)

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

// Principal reads an event of the principal family. For a PrincipalErased it returns the erased
// principal's identifier and used true; every other type, including one that the family adds
// later, is not used. A value that cannot be decoded as a PrincipalErased, or that names no
// principal, is an error.
func Principal(eventType string, value []byte) (principal string, used bool, err error) {
	if eventType != PrincipalErased {
		return "", false, nil
	}
	var erased gen.PrincipalErased
	if err := proto.Unmarshal(value, &erased); err != nil {
		return "", true, fmt.Errorf("events: %s: %w", eventType, err)
	}
	if erased.GetPrincipalId() == "" {
		return "", true, errors.New("events: the PrincipalErased names no principal")
	}
	return erased.GetPrincipalId(), true, nil
}
