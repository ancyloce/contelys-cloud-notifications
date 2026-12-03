package events

// The Go types of the organization and principal families are generated from their schemas in the
// contracts module at the version that go.mod requires, by buf and protoc-gen-go at pinned
// versions, and committed under gen/ (Notifications ADR 0002). Run go generate ./... with
// GOWORK=off to regenerate them. buf reads --path from the directory it runs in, so it runs in the
// contracts module and writes back here. go generate expands $NAME itself, so the shell's own
// variables are written with $DOLLAR.
//
//go:generate sh -c "here=\"$DOLLAR(pwd)\" && cd \"$(go list -m -f '{{.Dir}}' github.com/ancyloce/contelys-cloud-contracts)\" && go run github.com/bufbuild/buf/cmd/buf@v1.73.0 generate --template \"${DOLLAR}here/buf.gen.yaml\" -o \"${DOLLAR}here\" --path events/contelys/organization_access/v1/organization.proto --path events/contelys/identity/v1/principal.proto"
