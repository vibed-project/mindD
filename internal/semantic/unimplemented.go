package semantic

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
)

// The proto declares fields this server cannot act on yet. gRPC would drop them
// silently, so a request that sets one is refused: ignoring a record field
// would lose it. Remove a check in the change that implements its field.

func notImplemented(field string) error {
	return status.Errorf(codes.Unimplemented, "%s is not implemented by this server", field)
}

func checkRecordFields(r *semanticv1.Record) error {
	if len(r.GetDerivedFrom()) > 0 {
		return notImplemented("Record.derived_from")
	}
	return nil
}
