//go:build contract

package contract

import (
	"slices"
	"testing"
)

// Notifications calls lookUpInvitation with a workload token, which Identity issues only as
// Organization Access's access file permits, and reads the four fields that the contract requires.
func TestTheInvitationLookupIsOpenToNotificationsWithItsFourFields(t *testing.T) {
	var access struct {
		Operations map[string][]string `yaml:"operations"`
	}
	read(t, mounted, "access/organization-access.yaml", &access)
	if !slices.Contains(access.Operations["lookUpInvitation"], "notifications") {
		t.Errorf("Organization Access's access file lists %v for lookUpInvitation, without notifications", access.Operations["lookUpInvitation"])
	}

	for _, source := range openAPISources {
		t.Run(source.name, func(t *testing.T) {
			var contract struct {
				Paths map[string]struct {
					Get *struct {
						OperationID string                `yaml:"operationId"`
						Security    []map[string][]string `yaml:"security"`
					} `yaml:"get"`
				} `yaml:"paths"`
				Components struct {
					Schemas map[string]struct {
						Required []string `yaml:"required"`
					} `yaml:"schemas"`
				} `yaml:"components"`
			}
			read(t, source.files, "openapi/organization-access/openapi.yaml", &contract)
			lookup := contract.Paths["/internal/v1/invitations/{invitation}"].Get
			if lookup == nil || lookup.OperationID != "lookUpInvitation" {
				t.Fatal("Organization Access's contract has no lookUpInvitation at GET /internal/v1/invitations/{invitation}")
			}
			if len(lookup.Security) != 1 {
				t.Errorf("lookUpInvitation asks for %v, want a workload token", lookup.Security)
			} else if _, workload := lookup.Security[0]["workloadToken"]; !workload {
				t.Errorf("lookUpInvitation asks for %v, want a workload token", lookup.Security)
			}
			required := contract.Components.Schemas["InvitationLookup"].Required
			for _, field := range []string{"address", "valid", "organizationName", "role"} {
				if !slices.Contains(required, field) {
					t.Errorf("the answer of lookUpInvitation does not require %s: %v", field, required)
				}
			}
		})
	}
}
