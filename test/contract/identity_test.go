//go:build contract

// Package contract holds Notifications' fast checks against the shared contracts (Notifications
// ADR 0002): each call that it makes, and each producer's event that it reads, against every
// baseline of the contracts (ADR 0057), which only this target reads.
package contract

import (
	"io/fs"
	"os"
	"slices"
	"testing"

	"go.yaml.in/yaml/v3"
)

// mounted is the shared contracts' directory, mounted beside Notifications in the parent
// repository. The access files are read from it alone: an access file grants what Identity issues
// now, and the contracts module embeds none.
var mounted = os.DirFS(parent + "/contracts")

// identityContract is Identity's OpenAPI contract, as Notifications reads it: each operation by
// path and method, and the schemas.
type identityContract struct {
	Paths map[string]map[string]struct {
		OperationID string           `yaml:"operationId"`
		Security    []map[string]any `yaml:"security"`
		RequestBody struct {
			Content map[string]struct {
				Schema struct {
					Ref string `yaml:"$ref"`
				} `yaml:"schema"`
			} `yaml:"content"`
		} `yaml:"requestBody"`
		Responses map[string]struct {
			Content map[string]struct {
				Schema struct {
					Ref string `yaml:"$ref"`
				} `yaml:"schema"`
			} `yaml:"content"`
		} `yaml:"responses"`
	} `yaml:"paths"`
	Components struct {
		Schemas map[string]openapiSchema `yaml:"schemas"`
	} `yaml:"components"`
}

// openapiSchema is a schema of a contract, as far as Notifications reads the type of a field: its
// own type and format, the schema that its $ref names, or the one member of its allOf, which a
// field wraps a $ref in to give it a description of its own.
type openapiSchema struct {
	Type       string                   `yaml:"type"`
	Format     string                   `yaml:"format"`
	Ref        string                   `yaml:"$ref"`
	AllOf      []openapiSchema          `yaml:"allOf"`
	Required   []string                 `yaml:"required"`
	Properties map[string]openapiSchema `yaml:"properties"`
	Enum       []string                 `yaml:"enum"`
}

// resolved is the schema that gives s its type: s itself, or the schema that its $ref names among
// schemas, or the one member of its allOf, followed until one has a type. It is the zero schema
// when s names no single type.
func resolved(s openapiSchema, schemas map[string]openapiSchema) openapiSchema {
	// An allOf is a part of the contract's tree, so entering one always ends. A walk that follows
	// more $refs than there are schemas follows one of them twice, which is a cycle.
	for refs := 0; refs <= len(schemas); {
		switch {
		case s.Type != "":
			return s
		case s.Ref != "":
			s = schemas[schemaOf(s.Ref)]
			refs++
		case len(s.AllOf) == 1:
			s = s.AllOf[0]
		default:
			return openapiSchema{}
		}
	}
	return openapiSchema{}
}

// schemaOf is the name of the schema that ref names under components.
func schemaOf(ref string) string {
	const prefix = "#/components/schemas/"
	if len(ref) <= len(prefix) || ref[:len(prefix)] != prefix {
		return ""
	}
	return ref[len(prefix):]
}

// Notifications requests its workload tokens through the shared service library, which posts the
// one field target with HTTP Basic and reads the two fields token and expiresAt of the answer.
// Every baseline of Identity's contract gives issueWorkloadToken so.
func TestTheWorkloadTokenRequestIsWhatEveryBaselineGives(t *testing.T) {
	for _, b := range baselines(t, identity) {
		t.Run(b.name, func(t *testing.T) {
			var contract identityContract
			read(t, b.openapi, "openapi/identity/openapi.yaml", &contract)
			issue, ok := contract.Paths["/internal/v1/workload-tokens"]["post"]
			if !ok || issue.OperationID != "issueWorkloadToken" {
				t.Fatal("Identity's contract has no issueWorkloadToken at POST /internal/v1/workload-tokens")
			}
			if len(issue.Security) != 1 || issue.Security[0]["deployableSecret"] == nil {
				t.Errorf("issueWorkloadToken asks for %v, want the deployable's secret", issue.Security)
			}
			request := contract.Components.Schemas[schemaOf(issue.RequestBody.Content["application/json"].Schema.Ref)]
			if _, named := request.Properties["target"]; !named || !slices.Contains(request.Required, "target") {
				t.Errorf("the request of issueWorkloadToken does not require target: %v", request.Required)
			}
			answer := contract.Components.Schemas[schemaOf(issue.Responses["200"].Content["application/json"].Schema.Ref)]
			for _, field := range []string{"token", "expiresAt"} {
				if !slices.Contains(answer.Required, field) {
					t.Errorf("the answer of issueWorkloadToken does not require %s: %v", field, answer.Required)
				}
			}
			schemas := contract.Components.Schemas
			if token := resolved(answer.Properties["token"], schemas); token.Type != "string" {
				t.Errorf("token in the answer of issueWorkloadToken is of type %q, and the library reads a string", token.Type)
			}
			if expires := resolved(answer.Properties["expiresAt"], schemas); expires.Type != "string" || expires.Format != "date-time" {
				t.Errorf("expiresAt in the answer of issueWorkloadToken is %q %q, and the library reads a date-time", expires.Type, expires.Format)
			}
		})
	}
}

// Notifications calls lookUpPrincipals with a workload token, which Identity issues only as its
// access file permits. The fields of the answer that Notifications reads join with ticket T07,
// which makes the first call.
func TestThePrincipalLookupIsOpenToNotifications(t *testing.T) {
	var access struct {
		Operations map[string][]string `yaml:"operations"`
	}
	read(t, mounted, "access/identity.yaml", &access)
	if !slices.Contains(access.Operations["lookUpPrincipals"], "notifications") {
		t.Errorf("Identity's access file lists %v for lookUpPrincipals, without notifications", access.Operations["lookUpPrincipals"])
	}
	for _, b := range baselines(t, identity) {
		t.Run(b.name, func(t *testing.T) {
			var contract identityContract
			read(t, b.openapi, "openapi/identity/openapi.yaml", &contract)
			lookup, ok := contract.Paths["/internal/v1/principal-lookups"]["post"]
			if !ok || lookup.OperationID != "lookUpPrincipals" {
				t.Fatal("Identity's contract has no lookUpPrincipals at POST /internal/v1/principal-lookups")
			}
			if len(lookup.Security) != 1 || lookup.Security[0]["workloadToken"] == nil {
				t.Errorf("lookUpPrincipals asks for %v, want a workload token", lookup.Security)
			}
		})
	}
}

// Notifications' readiness signal of Identity reads the key set with no token, through Edge's
// internal listener.
func TestTheKeySetThatTheIdentitySignalReadsNeedsNoToken(t *testing.T) {
	for _, b := range baselines(t, identity) {
		t.Run(b.name, func(t *testing.T) {
			var contract identityContract
			read(t, b.openapi, "openapi/identity/openapi.yaml", &contract)

			keys, ok := contract.Paths["/internal/v1/keys"]["get"]
			if !ok || keys.OperationID != "getKeys" {
				t.Fatalf("Identity's contract has no getKeys at GET /internal/v1/keys")
			}
			if len(keys.Security) != 0 {
				t.Errorf("getKeys asks for %v, want no token", keys.Security)
			}
		})
	}
}

// No deployable may call Notifications with a workload token, and it holds no protected writes.
func TestNotificationsAccessFileListsNoOperation(t *testing.T) {
	var access struct {
		ProtectedWrites *bool          `yaml:"protected_writes"`
		Operations      map[string]any `yaml:"operations"`
	}
	read(t, mounted, "access/notifications.yaml", &access)

	if access.ProtectedWrites == nil || *access.ProtectedWrites {
		t.Errorf("protected_writes is %v, want false", access.ProtectedWrites)
	}
	if len(access.Operations) != 0 {
		t.Errorf("operations are %v, want none", access.Operations)
	}
}

// read decodes the YAML file at path in files into into.
func read(t *testing.T, files fs.FS, path string, into any) {
	t.Helper()
	content, err := fs.ReadFile(files, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(content, into); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}
