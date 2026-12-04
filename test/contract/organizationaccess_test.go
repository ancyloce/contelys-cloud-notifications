//go:build contract

package contract

import (
	"slices"
	"testing"
)

// Notifications calls lookUpInvitation with a workload token, which Identity issues only as
// Organization Access's access file permits, and acts on what every baseline gives: the four fields
// that the answer requires, valid as a boolean, a 404 with the code not_found and a 401.
func TestTheInvitationLookupIsOpenToNotificationsWithWhatItActsOn(t *testing.T) {
	var access struct {
		Operations map[string][]string `yaml:"operations"`
	}
	read(t, mounted, "access/organization-access.yaml", &access)
	if !slices.Contains(access.Operations["lookUpInvitation"], "notifications") {
		t.Errorf("Organization Access's access file lists %v for lookUpInvitation, without notifications", access.Operations["lookUpInvitation"])
	}

	for _, b := range baselines(t) {
		t.Run(b.name, func(t *testing.T) {
			var contract struct {
				Paths map[string]struct {
					Get *struct {
						OperationID string                `yaml:"operationId"`
						Security    []map[string][]string `yaml:"security"`
						Responses   map[string]any        `yaml:"responses"`
					} `yaml:"get"`
				} `yaml:"paths"`
				Components struct {
					Schemas map[string]struct {
						Required   []string `yaml:"required"`
						Properties map[string]struct {
							Type string `yaml:"type"`
						} `yaml:"properties"`
						Enum []string `yaml:"enum"`
					} `yaml:"schemas"`
				} `yaml:"components"`
			}
			read(t, b.openapi, "openapi/organization-access/openapi.yaml", &contract)
			lookup := contract.Paths["/internal/v1/invitations/{invitation}"].Get
			if lookup == nil || lookup.OperationID != "lookUpInvitation" {
				t.Fatal("Organization Access's contract has no lookUpInvitation at GET /internal/v1/invitations/{invitation}")
			}
			if len(lookup.Security) != 1 {
				t.Errorf("lookUpInvitation asks for %v, want a workload token", lookup.Security)
			} else if _, workload := lookup.Security[0]["workloadToken"]; !workload {
				t.Errorf("lookUpInvitation asks for %v, want a workload token", lookup.Security)
			}
			answer := contract.Components.Schemas["InvitationLookup"]
			for _, field := range []string{"address", "valid", "organizationName", "role"} {
				if !slices.Contains(answer.Required, field) {
					t.Errorf("the answer of lookUpInvitation does not require %s: %v", field, answer.Required)
				}
			}
			if kind := answer.Properties["valid"].Type; kind != "boolean" {
				t.Errorf("valid in the answer of lookUpInvitation is of type %q, and Notifications reads a boolean", kind)
			}
			// A 404 with the code not_found suppresses the notification delivery, and a 401 gets a new
			// workload token.
			for _, status := range []string{"200", "401", "404"} {
				if _, answered := lookup.Responses[status]; !answered {
					t.Errorf("lookUpInvitation does not answer %s, on which Notifications acts", status)
				}
			}
			if codes := contract.Components.Schemas["OrganizationAccessErrorCode"].Enum; !slices.Contains(codes, "not_found") {
				t.Errorf("Organization Access's codes %v lack not_found, which tells Notifications that an invitation is unknown", codes)
			}
		})
	}
}
