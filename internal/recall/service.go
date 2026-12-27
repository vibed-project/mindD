package recall

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	rpccode "google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	contextv1 "github.com/vibed-project/mindD/gen/mindd/context/v1"
	"github.com/vibed-project/mindD/pkg/client"
	"github.com/vibed-project/mindD/pkg/client/wire"
)

// Recorder receives the service's measurements. Nil records nothing.
type Recorder interface {
	// Lane is one lane in one namespace: how long it took and its outcome,
	// as a gRPC code name ("OK", "PERMISSION_DENIED", ...).
	Lane(lane string, d time.Duration, code string)
	// Recall is one whole call: how long it took, the items by kind, and how
	// many candidates the budget left out.
	Recall(d time.Duration, kinds map[string]int, dropped int)
}

// Service implements the Context service's Recall.
type Service struct {
	contextv1.UnimplementedContextServer

	Backend  Backend
	Config   Config
	Recorder Recorder
	Logger   *slog.Logger
	// Gate, if set, admits a caller before anything is read: it returns the
	// context to read under, or the error to answer with.
	Gate func(ctx context.Context, token string) (context.Context, error)
}

// callerToken is the token the caller sent, without its "Bearer " prefix:
// the capability header, else an Authorization header.
func callerToken(ctx context.Context) (string, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	for _, key := range []string{wire.CapabilityHeader, "authorization"} {
		for _, v := range md.Get(key) {
			if v = Bearer(v); v != "" {
				return v, nil
			}
		}
	}
	return "", status.Errorf(codes.Unauthenticated, "recall needs the caller's token in %s or Authorization", wire.CapabilityHeader)
}

// Bearer strips an optional "Bearer" scheme, in any case, from a header value
// and returns the token, or "" when there is none.
func Bearer(v string) string {
	v = strings.TrimSpace(v)
	if len(v) >= 6 && strings.EqualFold(v[:6], "bearer") && (len(v) == 6 || v[6] == ' ') {
		v = strings.TrimSpace(v[6:])
	}
	return v
}

func codeName(err error) string {
	c := status.Code(err)
	if n, ok := rpccode.Code_name[int32(c)]; ok { //nolint:gosec // gRPC codes are small
		return n
	}
	return c.String()
}

// Recall implements contextv1.ContextServer.
func (s *Service) Recall(ctx context.Context, req *contextv1.RecallRequest) (*contextv1.RecallResponse, error) {
	token, err := callerToken(ctx)
	if err != nil {
		return nil, err
	}
	return s.RecallAs(ctx, token, req)
}

// RecallAs recalls on behalf of the caller whose token is given, for a
// surface other than gRPC (MCP) that reads the token itself. An empty token is
// Unauthenticated.
func (s *Service) RecallAs(ctx context.Context, token string, req *contextv1.RecallRequest) (*contextv1.RecallResponse, error) {
	start := time.Now()
	if token == "" {
		return nil, status.Error(codes.Unauthenticated, "recall needs the caller's token")
	}
	if s.Gate != nil {
		var err error
		if ctx, err = s.Gate(ctx, token); err != nil {
			return nil, err
		}
	}
	p, err := s.plan(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	// From here on every read carries the caller's token, and only it.
	ctx = client.WithCallToken(ctx, token)
	lists := s.runLanes(ctx, p)
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	resp := &contextv1.RecallResponse{}
	var ok []list
	for _, l := range lists {
		code := "OK"
		if l.err != nil {
			code = codeName(l.err)
		}
		if s.Recorder != nil {
			s.Recorder.Lane(laneName(l.lane), l.latency, code)
		}
		if req.GetExplain() {
			if resp.Explain == nil {
				resp.Explain = &contextv1.Explain{}
			}
			resp.Explain.Lanes = append(resp.Explain.Lanes, &contextv1.LaneExplain{
				Lane: l.lane, Namespace: l.namespace, Latency: durationpb.New(l.latency),
				Candidates: uint32(len(l.cands)), Code: code, //nolint:gosec // capped
			})
		}
		if l.err == nil {
			ok = append(ok, l)
			continue
		}
		// A caller whose token is not accepted gets nothing, not a bundle of
		// warnings.
		if status.Code(l.err) == codes.Unauthenticated {
			return nil, status.Error(codes.Unauthenticated, status.Convert(l.err).Message())
		}
		resp.Warnings = append(resp.Warnings, &contextv1.Warning{
			Lane: l.lane, Namespace: l.namespace, Code: code, Message: status.Convert(l.err).Message(),
		})
		if s.Logger != nil {
			s.Logger.Debug("recall lane failed", "lane", laneName(l.lane), "namespace", l.namespace, "code", code)
		}
	}

	fused := dedup(fuse(ok, s.Config), s.Config.maxPerDocument())
	kept, tokens, dropped := pack(fused, p.budget)
	kinds := map[string]int{}
	for _, f := range kept {
		f.item.Score = f.score
		f.item.Lanes = f.lanes
		resp.Items = append(resp.Items, f.item)
		kinds[kindName(f.item.GetKind())]++
		if req.GetExplain() {
			resp.Explain.Items = append(resp.Explain.Items, &contextv1.ItemExplain{Ref: f.item.GetRef(), Ranks: f.ranks})
		}
	}
	resp.ApproxTokens = uint32(tokens)  //nolint:gosec // capped
	resp.Dropped = uint32(dropped)      //nolint:gosec // capped
	resp.BundleId = bundleID(req, resp) // before anything time-dependent is added
	if s.Recorder != nil {
		s.Recorder.Recall(time.Since(start), kinds, dropped)
	}
	return resp, nil
}

func laneName(l contextv1.Lane) string {
	return strings.ToLower(strings.TrimPrefix(l.String(), "LANE_"))
}

func kindName(k contextv1.Item_Kind) string {
	return strings.ToLower(strings.TrimPrefix(k.String(), "KIND_"))
}

// bundleID hashes the request and what was returned: each item's reference,
// version, kind and score. The same request against the same memory gives
// the same id.
func bundleID(req *contextv1.RecallRequest, resp *contextv1.RecallResponse) string {
	h := sha256.New()
	b, _ := proto.MarshalOptions{Deterministic: true}.Marshal(req)
	h.Write(b)
	for _, it := range resp.GetItems() {
		r := it.GetRef()
		_, _ = fmt.Fprintf(h, "\x00%s\x00%s\x00%s\x00%s\x00%d\x00%.12g\x00%t",
			r.GetBlock(), r.GetNamespace(), r.GetId(), r.GetVersion(), it.GetKind(), it.GetScore(), it.GetTruncated())
	}
	return "rb_" + hex.EncodeToString(h.Sum(nil)[:16])
}

// plan resolves the request against the configuration: the scopes, the
// budget and the lanes that will run.
func (s *Service) plan(req *contextv1.RecallRequest) (plan, error) {
	p := plan{
		query: strings.TrimSpace(req.GetQuery()), session: req.GetSessionId(), asOf: req.GetAsOf(),
		filter: req.GetFilter(), hints: req.GetHints().GetEntities(), budget: s.Config.budget(req.GetBudget()),
	}
	sc := req.GetScopes()
	p.scopes = Scopes{
		Semantic: orDefault(sc.GetSemantic(), s.Config.Scopes.Semantic),
		Graph:    orDefault(sc.GetGraph(), s.Config.Scopes.Graph),
		Episodic: orDefault(sc.GetEpisodic(), s.Config.Scopes.Episodic),
	}
	if len(sc.GetKv()) > 0 {
		for _, k := range sc.GetKv() {
			p.scopes.KV = append(p.scopes.KV, KVKeys{Namespace: k.GetNamespace(), Keys: k.GetKeys()})
		}
	} else {
		p.scopes.KV = s.Config.Scopes.KV
	}

	asked := map[contextv1.Lane]bool{}
	for _, l := range req.GetLanes() {
		if l == contextv1.Lane_LANE_UNSPECIFIED {
			return p, errors.New("lanes: LANE_UNSPECIFIED is not a lane")
		}
		asked[l] = true
	}
	all := len(asked) == 0
	var errs []error
	want := func(l contextv1.Lane, can bool, why string) bool {
		if !all && asked[l] && !can {
			errs = append(errs, errors.New(why))
		}
		return (all || asked[l]) && can
	}
	p.semantic = want(contextv1.Lane_LANE_SEMANTIC, p.query != "" && len(p.scopes.Semantic) > 0,
		"the semantic lane needs a query and a semantic namespace")
	p.graph = want(contextv1.Lane_LANE_GRAPH, (p.query != "" && len(p.scopes.Semantic) > 0 || len(p.hints) > 0) && len(p.scopes.Graph) > 0,
		"the graph lane needs a graph namespace, and a query or hints.entities to start from")
	p.episodic = want(contextv1.Lane_LANE_EPISODIC, p.session != "" && len(p.scopes.Episodic) > 0,
		"the episodic lane needs a session_id and an episodic namespace")
	p.kv = want(contextv1.Lane_LANE_KV, len(p.scopes.KV) > 0, "the kv lane needs keys in scopes.kv")
	if err := errors.Join(errs...); err != nil {
		return p, err
	}
	if !p.semantic && !p.graph && !p.episodic && !p.kv {
		return p, errors.New("nothing to recall: give a query, a session_id or kv keys, with namespaces to read")
	}

	n, keys := 0, 0
	for _, on := range []struct {
		run bool
		ns  []string
	}{{p.semantic, p.scopes.Semantic}, {p.graph, p.scopes.Graph}, {p.episodic, p.scopes.Episodic}} {
		if on.run {
			n += len(on.ns)
			for _, ns := range on.ns {
				if ns == "" {
					return p, errors.New("scopes: a namespace is empty")
				}
			}
		}
	}
	if p.kv {
		for _, k := range p.scopes.KV {
			n++
			keys += len(k.Keys)
			if k.Namespace == "" || len(k.Keys) == 0 {
				return p, errors.New("scopes.kv: each entry needs a namespace and keys")
			}
		}
	}
	if n > CapNamespaces {
		return p, fmt.Errorf("scopes name %d namespaces; at most %d per call", n, CapNamespaces)
	}
	if keys > CapKVKeys {
		return p, fmt.Errorf("scopes.kv names %d keys; at most %d per call", keys, CapKVKeys)
	}
	if len(p.hints) > MaxSeeds {
		return p, fmt.Errorf("hints.entities names %d ids; at most %d", len(p.hints), MaxSeeds)
	}
	return p, nil
}

func orDefault(v, def []string) []string {
	if len(v) > 0 {
		return v
	}
	return def
}

// runLanes runs every lane in every namespace at once. The graph lane starts
// from the semantic hits, so it waits for the semantic lane; the others do
// not wait for anything. Lists come back in a fixed order.
func (s *Service) runLanes(ctx context.Context, p plan) []list {
	var semantic, graph, episodic, kv []list
	var wg sync.WaitGroup
	if p.episodic {
		episodic = make([]list, len(p.scopes.Episodic))
		for i, ns := range p.scopes.Episodic {
			wg.Go(func() { episodic[i] = s.episodicLane(ctx, p, ns) })
		}
	}
	if p.kv {
		kv = make([]list, len(p.scopes.KV))
		for i, k := range p.scopes.KV {
			wg.Go(func() { kv[i] = s.kvLane(ctx, k) })
		}
	}
	wg.Go(func() {
		var inner sync.WaitGroup
		if p.semantic {
			semantic = make([]list, len(p.scopes.Semantic))
			for i, ns := range p.scopes.Semantic {
				inner.Go(func() { semantic[i] = s.semanticLane(ctx, p, ns) })
			}
			inner.Wait()
		}
		if !p.graph {
			return
		}
		// Seeds: the semantic hits in fused order.
		var ids []string
		var good []list
		for _, l := range semantic {
			if l.err == nil {
				good = append(good, l)
			}
		}
		for _, f := range fuse(good, s.Config) {
			ids = append(ids, f.item.GetRef().GetId())
			if len(ids) == MaxSeeds {
				break
			}
		}
		graph = make([]list, len(p.scopes.Graph))
		for i, ns := range p.scopes.Graph {
			inner.Go(func() { graph[i] = s.graphLane(ctx, p, ns, ids) })
		}
		inner.Wait()
	})
	wg.Wait()
	return append(append(append(semantic, graph...), episodic...), kv...)
}
