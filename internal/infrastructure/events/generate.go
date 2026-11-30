package events

// The Go types of the organization family are generated from its schema in the contracts module at
// the version that go.mod requires, by buf and protoc-gen-go at pinned versions, and committed
// under gen/ (Notifications ADR 0002). Run go generate ./... with GOWORK=off to regenerate them.
// buf reads --path from the directory it runs in, so it runs in the contracts module and writes
// back here.
//
//go:generate sh -c "here=\"$PWD\" && cd \"$(go list -m -f '{{.Dir}}' github.com/ancyloce/contelys-cloud-contracts)\" && go run github.com/bufbuild/buf/cmd/buf@v1.73.0 generate --template \"$here/buf.gen.yaml\" -o \"$here\" --path events/contelys/organization_access/v1/organization.proto"
