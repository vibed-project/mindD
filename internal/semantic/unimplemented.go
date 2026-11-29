package semantic

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
)

// The proto declares fields this server cannot act on yet. gRPC would drop them
// silently, so a request that sets one is refused: ignoring ExpireRequest.doc_id
// would widen an expiry from one document to everything the filter matches,
// ignoring a search restriction would return too much, and ignoring a record
// field would lose it. Remove a check in the change that implements its field.

func notImplemented(field string) error {
	return status.Errorf(codes.Unimplemented, "%s is not implemented by this server", field)
}

func checkRecordFields(r *semanticv1.Record) error {
	switch {
	case len(r.GetDerivedFrom()) > 0:
		return notImplemented("Record.derived_from")
	case r.GetDocId() != "":
		return notImplemented("Record.doc_id")
	case r.GetChunkIndex() != 0:
		return notImplemented("Record.chunk_index")
	case r.GetUri() != "":
		return notImplemented("Record.uri")
	case r.GetContentType() != "":
		return notImplemented("Record.content_type")
	case r.GetModality() != semanticv1.Modality_MODALITY_UNSPECIFIED:
		return notImplemented("Record.modality")
	}
	return nil
}

func checkSearchFields(req *semanticv1.SearchRequest) error {
	switch {
	case req.GetDocId() != "":
		return notImplemented("SearchRequest.doc_id")
	case len(req.GetModalities()) > 0:
		return notImplemented("SearchRequest.modalities")
	}
	return nil
}

func checkExpireFields(req *semanticv1.ExpireRequest) error {
	if req.GetDocId() != "" {
		return notImplemented("ExpireRequest.doc_id")
	}
	return nil
}
