//go:build contract

package contract

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/bufbuild/protocompile"
	"github.com/bufbuild/protocompile/linker"
	"google.golang.org/protobuf/reflect/protoreflect"

	events "github.com/ancyloce/contelys-cloud-notifications/internal/infrastructure/events/gen"
)

// readEvents are the events whose fields Notifications reads, each by its message, which names its
// ce_type, in the schema file of its family under events/, with the neighbour that produces it
// and the fields that the consumers read. Every other event of a subscribed family is skipped by
// its type and read no further. Projects' ProjectCreated joins with ticket T07.
var readEvents = []struct {
	message  protoreflect.MessageDescriptor
	file     string
	producer neighbour
	fields   []protoreflect.Name
}{
	{(&events.InvitationIssued{}).ProtoReflect().Descriptor(), "contelys/organization_access/v1/organization.proto", organizationAccess,
		[]protoreflect.Name{"invitation_id"}},
	{(&events.PrincipalErased{}).ProtoReflect().Descriptor(), "contelys/identity/v1/principal.proto", identity,
		[]protoreflect.Name{"principal_id"}},
}

// Notifications reads each event that it uses as every baseline of its producer gives its schema
// (ADR 0057): the message of its ce_type exists, and each field that Notifications reads has the
// number, the type and the cardinality of the Go type that Notifications decodes it with. A field
// that a baseline renumbers, retypes or removes fails here, before an event of that producer's
// version would decode as an empty field.
func TestNotificationsReadsEachEventAsEveryBaselineGivesIt(t *testing.T) {
	for _, read := range readEvents {
		for _, b := range baselines(t, read.producer) {
			t.Run(string(read.message.Name())+" in "+b.name, func(t *testing.T) {
				schema := compile(t, b.dir, read.file)
				found, ok := schema.FindDescriptorByName(read.message.FullName()).(protoreflect.MessageDescriptor)
				if !ok {
					t.Fatalf("%s holds no message %s, the ce_type that Notifications reads", read.file, read.message.FullName())
				}
				for _, name := range read.fields {
					want, got := read.message.Fields().ByName(name), found.Fields().ByName(name)
					switch {
					case got == nil:
						t.Errorf("%s has no field %s, which Notifications reads", read.message.FullName(), name)
					case got.Number() != want.Number() || got.Kind() != want.Kind() || got.Cardinality() != want.Cardinality():
						t.Errorf("%s.%s is %v %v = %d, and Notifications reads it as %v %v = %d", read.message.FullName(), name,
							got.Cardinality(), got.Kind(), got.Number(), want.Cardinality(), want.Kind(), want.Number())
					}
				}
			})
		}
	}
}

// compile compiles the schema file of a baseline whose directory is dir, with the files that it
// imports from the same tree and from Protobuf's own.
func compile(t *testing.T, dir, file string) linker.File {
	t.Helper()
	compiler := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{ImportPaths: []string{filepath.Join(dir, "events")}}),
	}
	compiled, err := compiler.Compile(context.Background(), file)
	if err != nil {
		t.Fatalf("compile %s: %v", file, err)
	}
	return compiled[0]
}
