package kv

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/vibed-project/mindD/internal/auth"

	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
)

const Block = "kv"

// Service implements the generated KVServer.
type Service struct {
	kvv1.UnimplementedKVServer
	reg             *Registry
	tenantIsolation bool
}

func NewService(reg *Registry, tenantIsolation bool) *Service {
	return &Service{reg: reg, tenantIsolation: tenantIsolation}
}

// namespaceDriver authorizes the request and returns the backing driver plus
// the storage namespace to address it by. The storage namespace is the
// requested (config) namespace qualified with the caller's tenant when tenant
// isolation is enabled, so drivers never see cross-tenant data. Resolution and
// the capability scope check both use the config namespace.
func (s *Service) namespaceDriver(ctx context.Context, requested string, op auth.Op) (Driver, auth.View, error) {
	v, err := auth.Authorize(ctx, Block, requested, op, s.tenantIsolation)
	if err != nil {
		return nil, auth.View{}, err
	}
	d, ok := s.reg.Resolve(requested)
	if !ok {
		return nil, auth.View{}, status.Errorf(codes.NotFound, "namespace %q not configured", requested)
	}
	return d, v, nil
}

// keyDriver is namespaceDriver for an operation on one key: the key must lie
// inside the token's key_prefixes.
func (s *Service) keyDriver(ctx context.Context, requested, key string, op auth.Op) (Driver, string, error) {
	d, view, err := s.namespaceDriver(ctx, requested, op)
	if err != nil {
		return nil, "", err
	}
	if !view.Keys.Permits(key) {
		return nil, "", auth.KeyDenied(key)
	}
	return d, view.Namespace, nil
}

func (s *Service) Get(ctx context.Context, req *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	if req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "key required")
	}
	d, ns, err := s.keyDriver(ctx, req.GetNamespace(), req.GetKey(), auth.OpKVGet)
	if err != nil {
		return nil, err
	}
	rec, err := d.Get(ctx, ns, req.GetKey())
	if errors.Is(err, ErrNotFound) {
		return &kvv1.GetResponse{Found: false}, nil
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get: %v", err)
	}
	return recordToGetResponse(rec), nil
}

func (s *Service) MultiGet(ctx context.Context, req *kvv1.MultiGetRequest) (*kvv1.MultiGetResponse, error) {
	d, view, err := s.namespaceDriver(ctx, req.GetNamespace(), auth.OpKVGet)
	if err != nil {
		return nil, err
	}
	for _, k := range req.GetKeys() {
		if !view.Keys.Permits(k) {
			return nil, auth.KeyDenied(k)
		}
	}
	recs, err := d.MultiGet(ctx, view.Namespace, req.GetKeys())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "multiget: %v", err)
	}
	resp := &kvv1.MultiGetResponse{Items: make([]*kvv1.KVItem, 0, len(recs))}
	for _, r := range recs {
		resp.Items = append(resp.Items, recordToItem(r))
	}
	return resp, nil
}

func (s *Service) Put(ctx context.Context, req *kvv1.PutRequest) (*kvv1.PutResponse, error) {
	if req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "key required")
	}
	d, ns, err := s.keyDriver(ctx, req.GetNamespace(), req.GetKey(), auth.OpKVPut)
	if err != nil {
		return nil, err
	}
	opts := PutOptions{
		Value:       req.GetValue(),
		ContentType: req.GetContentType(),
		Metadata:    req.GetMetadata(),
	}
	if req.Ttl != nil {
		opts.TTL = req.GetTtl().AsDuration()
	}
	if req.IfVersion != nil {
		v := req.GetIfVersion()
		opts.IfVersion = &v
	}
	rec, err := d.Put(ctx, ns, req.GetKey(), opts)
	if errors.Is(err, ErrVersionMismatch) {
		return nil, status.Error(codes.FailedPrecondition, "version mismatch")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "put: %v", err)
	}
	return &kvv1.PutResponse{
		Version:   rec.Version,
		CreatedAt: tsOrNil(rec.CreatedAt),
		ExpiresAt: tsOrNil(rec.ExpiresAt),
	}, nil
}

func (s *Service) Delete(ctx context.Context, req *kvv1.DeleteRequest) (*kvv1.DeleteResponse, error) {
	if req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "key required")
	}
	d, ns, err := s.keyDriver(ctx, req.GetNamespace(), req.GetKey(), auth.OpKVDelete)
	if err != nil {
		return nil, err
	}
	opts := DeleteOptions{}
	if req.IfVersion != nil {
		v := req.GetIfVersion()
		opts.IfVersion = &v
	}
	existed, err := d.Delete(ctx, ns, req.GetKey(), opts)
	if errors.Is(err, ErrVersionMismatch) {
		return nil, status.Error(codes.FailedPrecondition, "version mismatch")
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "delete: %v", err)
	}
	return &kvv1.DeleteResponse{Existed: existed}, nil
}

func (s *Service) Scan(req *kvv1.ScanRequest, stream kvv1.KV_ScanServer) error {
	ctx := stream.Context()
	d, view, err := s.namespaceDriver(ctx, req.GetNamespace(), auth.OpKVScan)
	if err != nil {
		return err
	}
	// A key-confined token scans each permitted prefix under the requested
	// one in turn. The prefixes are sorted and disjoint, so the keys come out
	// in one global order and start_after still resumes a scan.
	limit := req.GetLimit()
	sent := uint32(0)
	for _, prefix := range view.Keys.Clip(req.GetKeyPrefix()) {
		if limit > 0 && sent >= limit {
			break
		}
		opts := ScanOptions{
			KeyPrefix:     prefix,
			IncludeValues: req.GetIncludeValues(),
			StartAfter:    req.GetStartAfter(),
		}
		if limit > 0 {
			opts.Limit = limit - sent
		}
		err = d.Scan(ctx, view.Namespace, opts, func(r Record) error {
			sent++
			return stream.Send(recordToItem(r))
		})
		if err != nil {
			return status.Errorf(codes.Internal, "scan: %v", err)
		}
	}
	return nil
}

func recordToGetResponse(r Record) *kvv1.GetResponse {
	return &kvv1.GetResponse{
		Found:       true,
		Value:       r.Value,
		ContentType: r.ContentType,
		CreatedAt:   tsOrNil(r.CreatedAt),
		ExpiresAt:   tsOrNil(r.ExpiresAt),
		Version:     r.Version,
		Metadata:    r.Metadata,
	}
}

func recordToItem(r Record) *kvv1.KVItem {
	return &kvv1.KVItem{
		Key:         r.Key,
		Value:       r.Value,
		CreatedAt:   tsOrNil(r.CreatedAt),
		ExpiresAt:   tsOrNil(r.ExpiresAt),
		Version:     r.Version,
		Metadata:    r.Metadata,
		ContentType: r.ContentType,
	}
}

func tsOrNil(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}
