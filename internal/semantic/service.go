package semantic

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/lineage"

	semanticv1 "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
)

const Block = "semantic"

const defaultTopK = 10

// opListDerived labels ListDerived's metrics. It is not a capability op: the
// call needs semantic.search.
const opListDerived auth.Op = "semantic.list_derived"

// maxMultiGetIDs bounds one MultiGet.
const maxMultiGetIDs = 256

// Service implements the generated SemanticServer.
type Service struct {
	semanticv1.UnimplementedSemanticServer
	reg             *Registry
	instr           *instruments
	tenantIsolation bool
}

func NewService(reg *Registry, tenantIsolation bool) *Service {
	return &Service{reg: reg, instr: newInstruments(), tenantIsolation: tenantIsolation}
}

// resolve authorizes a call that does not address records by id (Expire) and
// returns the bound namespace plus the storage tenant to scope its records by
// (the caller's tenant when isolation is enabled, else ""). The semantic
// driver stores/searches by (tenant, id). A token confined to key prefixes is
// refused here.
func (s *Service) resolve(ctx context.Context, namespace string, op auth.Op) (BoundNamespace, string, error) {
	b, v, err := s.resolveView(ctx, namespace, op)
	if err != nil {
		return BoundNamespace{}, "", err
	}
	if !v.Keys.All {
		// Expire selects by filter and doc_id, not by id: a token confined to
		// key prefixes could reach records outside them.
		return BoundNamespace{}, "", status.Errorf(codes.PermissionDenied,
			"%s is not available to a token confined to key prefixes in %s/%s", op, Block, namespace)
	}
	return b, v.Tenant, nil
}

// resolveView is resolve for the calls that honour key_prefixes: it returns
// the whole View, whose Keys the caller applies.
func (s *Service) resolveView(ctx context.Context, namespace string, op auth.Op) (BoundNamespace, auth.View, error) {
	v, err := auth.Authorize(ctx, Block, namespace, op, s.tenantIsolation)
	if err != nil {
		return BoundNamespace{}, auth.View{}, err
	}
	b, ok := s.reg.Resolve(namespace)
	if !ok {
		return BoundNamespace{}, auth.View{}, status.Errorf(codes.NotFound, "namespace %q not configured", namespace)
	}
	return b, v, nil
}

// checkIDs refuses ids outside a confined token's key prefixes.
func checkIDs(keys auth.KeyFilter, ids ...string) error {
	for _, id := range ids {
		if !keys.Permits(id) {
			return auth.KeyDenied(id)
		}
	}
	return nil
}

func (s *Service) Upsert(ctx context.Context, req *semanticv1.UpsertRequest) (*semanticv1.UpsertResponse, error) {
	b, view, err := s.resolveView(ctx, req.GetNamespace(), auth.OpSemanticUpsert)
	if err != nil {
		return nil, err
	}
	tenant := view.Tenant
	pbRecs := req.GetRecords()
	if !view.Keys.All {
		for i, r := range pbRecs {
			if r.GetId() == "" {
				// A generated id would fall outside the prefixes.
				return nil, status.Errorf(codes.PermissionDenied,
					"records[%d]: a token confined to key prefixes must name the id", i)
			}
			if err := checkIDs(view.Keys, r.GetId()); err != nil {
				return nil, err
			}
			if err := checkIDs(view.Keys, r.GetSupersedes()...); err != nil {
				return nil, err
			}
		}
	}
	derivedFrom := make([][]lineage.Ref, len(pbRecs))
	for i, r := range pbRecs {
		if derivedFrom[i], err = lineage.ListFromProto(r.GetDerivedFrom()); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "records[%d].%v", i, err)
		}
		if _, ok := modalityFromProto(r.GetModality()); !ok {
			return nil, status.Errorf(codes.InvalidArgument, "records[%d]: unknown modality %d", i, r.GetModality())
		}
	}
	if len(pbRecs) == 0 {
		return &semanticv1.UpsertResponse{}, nil
	}

	dim := b.Embedder.Dimensions()

	// First pass: identify which records need embedding (have content but no
	// vector). Validate dimensions on records that already carry vectors.
	toEmbedIdx := make([]int, 0, len(pbRecs))
	toEmbedText := make([]string, 0, len(pbRecs))
	for i, r := range pbRecs {
		if len(r.GetVector()) > 0 {
			if len(r.GetVector()) != dim {
				return nil, status.Errorf(codes.InvalidArgument,
					"records[%d].vector dim %d != namespace dim %d", i, len(r.GetVector()), dim)
			}
			continue
		}
		if r.GetContent() == "" {
			return nil, status.Errorf(codes.InvalidArgument,
				"records[%d]: at least one of content or vector required", i)
		}
		toEmbedIdx = append(toEmbedIdx, i)
		toEmbedText = append(toEmbedText, r.GetContent())
	}

	var embedded [][]float32
	if len(toEmbedText) > 0 {
		embedded, err = b.Embedder.Embed(ctx, toEmbedText)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "embed: %v", err)
		}
		if len(embedded) != len(toEmbedText) {
			return nil, status.Errorf(codes.Internal,
				"embedder returned %d vectors for %d inputs", len(embedded), len(toEmbedText))
		}
		for i, v := range embedded {
			if len(v) != dim {
				return nil, status.Errorf(codes.Internal,
					"embedder returned dim %d, expected %d (vector %d)", len(v), dim, i)
			}
		}
	}

	recs := make([]Record, len(pbRecs))
	for i, r := range pbRecs {
		modality, _ := modalityFromProto(r.GetModality()) // validated above
		recs[i] = Record{
			Tenant:     tenant,
			ID:         r.GetId(),
			Content:    r.GetContent(),
			Payload:    r.GetPayload(),
			Vector:     r.GetVector(),
			Metadata:   r.GetMetadata(),
			ValidFrom:  tsToTime(r.GetValidFrom()),
			ValidTo:    tsToTime(r.GetValidTo()),
			DeletedAt:  tsToTime(r.GetDeletedAt()),
			Supersedes: r.GetSupersedes(),
			Source:     r.GetSource(),
			IfVersion:  r.IfVersion,

			DocID:       r.GetDocId(),
			ChunkIndex:  r.GetChunkIndex(),
			URI:         r.GetUri(),
			ContentType: r.GetContentType(),
			Modality:    modality.OrText(),
			DerivedFrom: derivedFrom[i],
		}
	}
	for j, idx := range toEmbedIdx {
		recs[idx].Vector = embedded[j]
	}

	upStart := time.Now()
	upErr := b.Driver.Upsert(ctx, recs)
	s.instr.backend(ctx, auth.OpSemanticUpsert, req.GetNamespace(), time.Since(upStart))
	if upErr != nil {
		if errors.Is(upErr, ErrVersionMismatch) {
			return nil, status.Error(codes.FailedPrecondition, "version mismatch")
		}
		return nil, status.Errorf(codes.Internal, "upsert: %v", upErr)
	}
	s.instr.result(ctx, auth.OpSemanticUpsert, req.GetNamespace(), len(recs))

	ids := make([]string, len(recs))
	versions := make([]uint64, len(recs))
	for i, r := range recs {
		ids[i] = r.ID
		versions[i] = r.Version
	}
	return &semanticv1.UpsertResponse{Ids: ids, Versions: versions}, nil
}

func (s *Service) Search(ctx context.Context, req *semanticv1.SearchRequest) (*semanticv1.SearchResponse, error) {
	b, view, err := s.resolveView(ctx, req.GetNamespace(), auth.OpSemanticSearch)
	if err != nil {
		return nil, err
	}

	// Validated before anything is embedded.
	modalities, err := modalityFilterFromProto(req.GetModalities())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}

	mode := searchModeFromProto(req.GetMode())
	queryText := req.GetQueryText()
	queryVec := req.GetQueryVector()

	// Resolve the dense query vector (needed for DENSE and HYBRID). SPARSE runs
	// on query_text alone and ignores any vector.
	switch mode {
	case ModeSparse:
		if queryText == "" {
			return nil, status.Error(codes.InvalidArgument, "query_text is required for sparse search")
		}
		queryVec = nil
	case ModeHybrid:
		if queryText == "" {
			return nil, status.Error(codes.InvalidArgument, "query_text is required for hybrid search")
		}
		if len(queryVec) > 0 {
			return nil, status.Error(codes.InvalidArgument, "query_vector is not supported with hybrid search; use query_text")
		}
		vs, err := b.Embedder.Embed(ctx, []string{queryText})
		if err != nil {
			return nil, status.Errorf(codes.Internal, "embed query: %v", err)
		}
		queryVec = vs[0]
	default: // dense
		switch {
		case queryText != "" && len(queryVec) > 0:
			return nil, status.Error(codes.InvalidArgument, "set query_text OR query_vector, not both")
		case queryText == "" && len(queryVec) == 0:
			return nil, status.Error(codes.InvalidArgument, "query_text or query_vector required")
		case queryText != "":
			vs, err := b.Embedder.Embed(ctx, []string{queryText})
			if err != nil {
				return nil, status.Errorf(codes.Internal, "embed query: %v", err)
			}
			queryVec = vs[0]
		}
	}
	if len(queryVec) > 0 {
		if dim := b.Embedder.Dimensions(); len(queryVec) != dim {
			return nil, status.Errorf(codes.InvalidArgument,
				"query vector dim %d != namespace dim %d", len(queryVec), dim)
		}
	}

	topK := req.GetTopK()
	if topK == 0 {
		topK = defaultTopK
	}

	preds, err := predicatesFromProto(req.GetPredicates())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}

	searchStart := time.Now()
	hits, err := b.Driver.Search(ctx, SearchOptions{
		Tenant:             view.Tenant,
		IDPrefixes:         view.Keys.Prefixes,
		QueryVector:        queryVec,
		QueryText:          queryText,
		Mode:               mode,
		RerankCandidateK:   req.GetRerankCandidateK(),
		TopK:               topK,
		Filter:             req.GetFilter(),
		Predicates:         preds,
		CreatedAfter:       tsToTime(req.GetCreatedAfter()),
		CreatedBefore:      tsToTime(req.GetCreatedBefore()),
		IncludePayload:     req.GetIncludePayload(),
		IncludeVector:      req.GetIncludeVector(),
		AsOf:               tsToTime(req.GetAsOf()),
		IncludeInvalidated: req.GetIncludeInvalidated(),
		IDsOnly:            req.GetIdsOnly(),
		DocID:              req.GetDocId(),
		Modalities:         modalities,
	})
	s.instr.backend(ctx, auth.OpSemanticSearch, req.GetNamespace(), time.Since(searchStart))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "search: %v", err)
	}
	s.instr.result(ctx, auth.OpSemanticSearch, req.GetNamespace(), len(hits))
	if len(hits) > 0 {
		s.instr.searchTopScore(ctx, req.GetNamespace(), hits[0].Score)
	}

	resp := &semanticv1.SearchResponse{Hits: make([]*semanticv1.Hit, len(hits))}
	for i, h := range hits {
		resp.Hits[i] = &semanticv1.Hit{
			Record: recordToProto(h.Record),
			Score:  h.Score,
		}
	}
	return resp, nil
}

func (s *Service) Delete(ctx context.Context, req *semanticv1.DeleteRequest) (*semanticv1.DeleteResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id required")
	}
	b, view, err := s.resolveView(ctx, req.GetNamespace(), auth.OpSemanticDelete)
	if err != nil {
		return nil, err
	}
	if err := checkIDs(view.Keys, req.GetId()); err != nil {
		return nil, err
	}
	tenant := view.Tenant
	delStart := time.Now()
	existed, err := b.Driver.Delete(ctx, req.GetId(), DeleteOptions{Tenant: tenant, Hard: req.GetHard()})
	s.instr.backend(ctx, auth.OpSemanticDelete, req.GetNamespace(), time.Since(delStart))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "delete: %v", err)
	}
	return &semanticv1.DeleteResponse{Existed: existed}, nil
}

func (s *Service) Expire(ctx context.Context, req *semanticv1.ExpireRequest) (*semanticv1.ExpireResponse, error) {
	action, ok := expireActionFromProto(req.GetAction())
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "action must be one of invalidate, soft_delete, hard_delete")
	}
	if req.GetMaxRows() == 0 {
		return nil, status.Error(codes.InvalidArgument, "max_rows must be > 0")
	}
	b, tenant, err := s.resolve(ctx, req.GetNamespace(), auth.OpSemanticExpire)
	if err != nil {
		return nil, err
	}
	expStart := time.Now()
	affected, err := b.Driver.Expire(ctx, ExpireOptions{
		Tenant:  tenant,
		Filter:  req.GetFilter(),
		DocID:   req.GetDocId(),
		Action:  action,
		MaxRows: req.GetMaxRows(),
	})
	s.instr.backend(ctx, auth.OpSemanticExpire, req.GetNamespace(), time.Since(expStart))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "expire: %v", err)
	}
	s.instr.result(ctx, auth.OpSemanticExpire, req.GetNamespace(), int(affected))
	return &semanticv1.ExpireResponse{Affected: affected}, nil
}

func (s *Service) Get(ctx context.Context, req *semanticv1.GetRequest) (*semanticv1.GetResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id required")
	}
	b, view, err := s.resolveView(ctx, req.GetNamespace(), auth.OpSemanticGet)
	if err != nil {
		return nil, err
	}
	if err := checkIDs(view.Keys, req.GetId()); err != nil {
		return nil, err
	}
	tenant := view.Tenant
	recs, err := s.get(ctx, b, req.GetNamespace(), []string{req.GetId()}, GetOptions{
		Tenant:             tenant,
		IncludePayload:     req.GetIncludePayload(),
		IncludeVector:      req.GetIncludeVector(),
		AsOf:               tsToTime(req.GetAsOf()),
		IncludeInvalidated: req.GetIncludeInvalidated(),
	})
	if err != nil {
		return nil, err
	}
	if len(recs) == 0 {
		return &semanticv1.GetResponse{}, nil
	}
	return &semanticv1.GetResponse{Found: true, Record: recordToProto(recs[0])}, nil
}

func (s *Service) MultiGet(ctx context.Context, req *semanticv1.MultiGetRequest) (*semanticv1.MultiGetResponse, error) {
	ids := req.GetIds()
	if len(ids) > maxMultiGetIDs {
		return nil, status.Errorf(codes.InvalidArgument, "at most %d ids per request, got %d", maxMultiGetIDs, len(ids))
	}
	for i, id := range ids {
		if id == "" {
			return nil, status.Errorf(codes.InvalidArgument, "ids[%d] is empty", i)
		}
	}
	b, view, err := s.resolveView(ctx, req.GetNamespace(), auth.OpSemanticGet)
	if err != nil {
		return nil, err
	}
	if err := checkIDs(view.Keys, ids...); err != nil {
		return nil, err
	}
	tenant := view.Tenant
	if len(ids) == 0 {
		return &semanticv1.MultiGetResponse{}, nil
	}
	recs, err := s.get(ctx, b, req.GetNamespace(), ids, GetOptions{
		Tenant:             tenant,
		IncludePayload:     req.GetIncludePayload(),
		IncludeVector:      req.GetIncludeVector(),
		AsOf:               tsToTime(req.GetAsOf()),
		IncludeInvalidated: req.GetIncludeInvalidated(),
	})
	if err != nil {
		return nil, err
	}
	resp := &semanticv1.MultiGetResponse{Records: make([]*semanticv1.Record, len(recs))}
	for i, r := range recs {
		resp.Records[i] = recordToProto(r)
	}
	return resp, nil
}

// get is the instrumented driver read behind Get and MultiGet.
func (s *Service) get(ctx context.Context, b BoundNamespace, namespace string, ids []string, opts GetOptions) ([]Record, error) {
	start := time.Now()
	recs, err := b.Driver.Get(ctx, ids, opts)
	s.instr.backend(ctx, auth.OpSemanticGet, namespace, time.Since(start))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get: %v", err)
	}
	s.instr.result(ctx, auth.OpSemanticGet, namespace, len(recs))
	return recs, nil
}

func (s *Service) Scan(req *semanticv1.ScanRequest, stream semanticv1.Semantic_ScanServer) error {
	ctx := stream.Context()
	b, view, err := s.resolveView(ctx, req.GetNamespace(), auth.OpSemanticScan)
	if err != nil {
		return err
	}
	// The driver call lasts as long as the client takes to read, so it is not
	// recorded as backend latency.
	var sent int
	var sendErr error
	err = b.Driver.Scan(ctx, ScanOptions{
		Tenant:             view.Tenant,
		IDPrefixes:         view.Keys.Prefixes,
		StartAfter:         req.GetStartAfter(),
		Limit:              req.GetLimit(),
		DocID:              req.GetDocId(),
		IncludePayload:     req.GetIncludePayload(),
		IncludeVector:      req.GetIncludeVector(),
		AsOf:               tsToTime(req.GetAsOf()),
		IncludeInvalidated: req.GetIncludeInvalidated(),
	}, func(r Record) error {
		if sendErr = stream.Send(recordToProto(r)); sendErr != nil {
			return sendErr
		}
		sent++
		return nil
	})
	s.instr.result(ctx, auth.OpSemanticScan, req.GetNamespace(), sent)
	switch {
	case sendErr != nil:
		return sendErr
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Err()
	case err != nil:
		return status.Errorf(codes.Internal, "scan: %v", err)
	}
	return nil
}

// derivedPage is the page-token section of Semantic/ListDerived.
const derivedPage = 'r'

func (s *Service) ListDerived(ctx context.Context, req *semanticv1.ListDerivedRequest) (*semanticv1.ListDerivedResponse, error) {
	ref := lineage.FromProto(req.GetRef())
	if err := ref.Validate(); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "ref: %v", err)
	}
	var startAfter string
	if token := req.GetPageToken(); token != "" {
		kind, last, err := lineage.ParsePageToken(token)
		if err != nil || kind != derivedPage {
			return nil, status.Error(codes.InvalidArgument, lineage.ErrPageToken.Error())
		}
		startAfter = last
	}
	b, view, err := s.resolveView(ctx, req.GetNamespace(), auth.OpSemanticSearch)
	if err != nil {
		return nil, err
	}
	limit := lineage.PageSize(req.GetLimit())
	start := time.Now()
	recs, err := b.Driver.ListDerived(ctx, ListDerivedOptions{
		Tenant:     view.Tenant,
		IDPrefixes: view.Keys.Prefixes,
		Ref:        ref,
		StartAfter: startAfter,
		// One more than the page, to learn whether another page follows.
		Limit:              limit + 1,
		IDsOnly:            !req.GetIncludeRecords(),
		IncludePayload:     req.GetIncludePayload(),
		IncludeVector:      req.GetIncludeVector(),
		AsOf:               tsToTime(req.GetAsOf()),
		IncludeInvalidated: req.GetIncludeInvalidated(),
	})
	// Reported under its own name: it shares Search's op but not its cost.
	s.instr.backend(ctx, opListDerived, req.GetNamespace(), time.Since(start))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list derived: %v", err)
	}
	resp := &semanticv1.ListDerivedResponse{}
	if uint64(len(recs)) > uint64(limit) {
		recs = recs[:limit]
		resp.NextPageToken = lineage.PageToken(derivedPage, recs[len(recs)-1].ID)
	}
	s.instr.result(ctx, opListDerived, req.GetNamespace(), len(recs))
	for _, r := range recs {
		resp.Ids = append(resp.Ids, r.ID)
		if req.GetIncludeRecords() {
			resp.Records = append(resp.Records, recordToProto(r))
		}
	}
	return resp, nil
}

// modalityFromProto maps the wire enum, keeping unspecified as is and
// reporting false for a value this server does not know.
func modalityFromProto(m semanticv1.Modality) (Modality, bool) {
	switch m {
	case semanticv1.Modality_MODALITY_UNSPECIFIED:
		return ModalityUnspecified, true
	case semanticv1.Modality_MODALITY_TEXT:
		return ModalityText, true
	case semanticv1.Modality_MODALITY_IMAGE:
		return ModalityImage, true
	case semanticv1.Modality_MODALITY_AUDIO:
		return ModalityAudio, true
	case semanticv1.Modality_MODALITY_STRUCTURED:
		return ModalityStructured, true
	default:
		return ModalityUnspecified, false
	}
}

func modalityToProto(m Modality) semanticv1.Modality {
	switch m {
	case ModalityImage:
		return semanticv1.Modality_MODALITY_IMAGE
	case ModalityAudio:
		return semanticv1.Modality_MODALITY_AUDIO
	case ModalityStructured:
		return semanticv1.Modality_MODALITY_STRUCTURED
	default:
		return semanticv1.Modality_MODALITY_TEXT
	}
}

// modalityFilterFromProto converts SearchRequest.modalities. Unspecified is
// rejected: in a filter it could mean "text" or "any".
func modalityFilterFromProto(pb []semanticv1.Modality) ([]Modality, error) {
	if len(pb) == 0 {
		return nil, nil
	}
	out := make([]Modality, len(pb))
	for i, p := range pb {
		m, ok := modalityFromProto(p)
		if !ok || m == ModalityUnspecified {
			return nil, fmt.Errorf("modalities[%d]: unknown or unspecified modality %d", i, p)
		}
		out[i] = m
	}
	return out, nil
}

// expireActionFromProto maps the wire enum to the driver action, reporting
// false for the unspecified/unknown value.
func expireActionFromProto(a semanticv1.ExpireAction) (ExpireAction, bool) {
	switch a {
	case semanticv1.ExpireAction_EXPIRE_ACTION_INVALIDATE:
		return ExpireInvalidate, true
	case semanticv1.ExpireAction_EXPIRE_ACTION_SOFT_DELETE:
		return ExpireSoftDelete, true
	case semanticv1.ExpireAction_EXPIRE_ACTION_HARD_DELETE:
		return ExpireHardDelete, true
	default:
		return ExpireActionUnspecified, false
	}
}

func recordToProto(r Record) *semanticv1.Record {
	out := &semanticv1.Record{
		Id:       r.ID,
		Content:  r.Content,
		Payload:  r.Payload,
		Vector:   r.Vector,
		Metadata: r.Metadata,
	}
	if !r.CreatedAt.IsZero() {
		out.CreatedAt = timestamppb.New(r.CreatedAt)
	}
	if !r.ValidFrom.IsZero() {
		out.ValidFrom = timestamppb.New(r.ValidFrom)
	}
	if !r.ValidTo.IsZero() {
		out.ValidTo = timestamppb.New(r.ValidTo)
	}
	if !r.DeletedAt.IsZero() {
		out.DeletedAt = timestamppb.New(r.DeletedAt)
	}
	out.Supersedes = r.Supersedes
	out.Source = r.Source
	out.Version = r.Version
	out.DerivedFrom = lineage.ListToProto(r.DerivedFrom)
	// An ids_only hit carries the id alone, so it gets no modality either.
	out.DocId = r.DocID
	out.ChunkIndex = r.ChunkIndex
	out.Uri = r.URI
	out.ContentType = r.ContentType
	if r.Modality != ModalityUnspecified {
		out.Modality = modalityToProto(r.Modality)
	}
	return out
}

// tsToTime converts an optional protobuf timestamp to a Go time, returning the
// zero time when the timestamp is nil.
func tsToTime(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime()
}

// predicatesFromProto converts and validates the wire predicates. A validation
// error is returned for the caller to surface as InvalidArgument.
func predicatesFromProto(pb []*semanticv1.FieldPredicate) ([]FieldPredicate, error) {
	if len(pb) == 0 {
		return nil, nil
	}
	out := make([]FieldPredicate, len(pb))
	for i, p := range pb {
		fp := FieldPredicate{
			Key:    p.GetKey(),
			Op:     predicateOpFromProto(p.GetOp()),
			Values: p.GetValues(),
		}
		if err := fp.Validate(); err != nil {
			return nil, err
		}
		out[i] = fp
	}
	return out, nil
}

func searchModeFromProto(m semanticv1.SearchMode) SearchMode {
	switch m {
	case semanticv1.SearchMode_SEARCH_MODE_SPARSE:
		return ModeSparse
	case semanticv1.SearchMode_SEARCH_MODE_HYBRID:
		return ModeHybrid
	default: // unspecified or dense
		return ModeDense
	}
}

func predicateOpFromProto(op semanticv1.PredicateOp) PredicateOp {
	switch op {
	case semanticv1.PredicateOp_PREDICATE_OP_EQ:
		return PredEQ
	case semanticv1.PredicateOp_PREDICATE_OP_NEQ:
		return PredNEQ
	case semanticv1.PredicateOp_PREDICATE_OP_GT:
		return PredGT
	case semanticv1.PredicateOp_PREDICATE_OP_GTE:
		return PredGTE
	case semanticv1.PredicateOp_PREDICATE_OP_LT:
		return PredLT
	case semanticv1.PredicateOp_PREDICATE_OP_LTE:
		return PredLTE
	case semanticv1.PredicateOp_PREDICATE_OP_IN:
		return PredIN
	default:
		return PredUnspecified
	}
}
