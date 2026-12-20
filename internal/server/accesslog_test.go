package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	kvv1 "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/kv"
	memdrv "github.com/vibed-project/mindD/internal/kv/drivers/memory"
	"github.com/vibed-project/mindD/internal/server"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

// rpcLines returns the access-log lines so far.
func (s *syncBuffer) rpcLines(t *testing.T) []map[string]any {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []map[string]any
	dec := json.NewDecoder(bytes.NewReader(s.b.Bytes()))
	for dec.More() {
		var line map[string]any
		require.NoError(t, dec.Decode(&line))
		if line["msg"] == "rpc" {
			out = append(out, line)
		}
	}
	return out
}

// Every access-log line of an authenticated call names the caller, whether the
// call is unary or streaming, served or denied. A call whose token was not
// verified names nobody.
func TestAccessLogNamesTheCaller(t *testing.T) {
	for _, tenantLabel := range []bool{false, true} {
		sec, pub, err := auth.GeneratePASETOKeyPair()
		require.NoError(t, err)
		v, err := auth.NewPASETOVerifier(config.PASETOConfig{PublicKeyHex: pub})
		require.NoError(t, err)
		reg := kv.NewRegistry()
		require.NoError(t, reg.Bind("scratchpad", memdrv.New(memdrv.Options{SweeperInterval: -1})))
		logs := &syncBuffer{}
		reader := sdkmetric.NewManualReader()
		srv, err := server.New(config.ServerConfig{ShutdownTimeout: 2 * time.Second}, server.Deps{
			Logger: slog.New(slog.NewJSONHandler(logs, nil)), Verifier: v, KV: reg,
			MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), TenantLabel: tenantLabel,
		})
		require.NoError(t, err)
		lis := bufconn.Listen(1 << 20)
		errs := srv.ServeListener(lis)
		conn, err := grpc.NewClient("passthrough:bufnet",
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close(); _ = reg.Close() })
		c := kvv1.NewKVClient(conn)

		tok, err := auth.IssuePASETO(sec, auth.Scope{
			Tenant: "acme", Agent: "bot", NamespacePattern: []string{"kv/scratchpad"}, AllowedOps: []string{"kv.put", "kv.scan"},
		}, time.Minute, "tid-1", auth.WithSubject("user:alice"))
		require.NoError(t, err)
		ctx := withToken(context.Background(), tok)
		scan := func(ctx context.Context) error {
			s, err := c.Scan(ctx, &kvv1.ScanRequest{Namespace: "scratchpad"})
			require.NoError(t, err)
			for {
				if _, err := s.Recv(); err != nil {
					if err == io.EOF {
						return nil
					}
					return err
				}
			}
		}

		_, err = c.Put(ctx, &kvv1.PutRequest{Namespace: "scratchpad", Key: "k", Value: []byte("v")})
		require.NoError(t, err)
		require.NoError(t, scan(ctx))
		_, err = c.Get(ctx, &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		forged := withToken(context.Background(), tok[:len(tok)-8]+"AAAAAAAA")
		_, err = c.Get(forged, &kvv1.GetRequest{Namespace: "scratchpad", Key: "k"})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		require.Equal(t, codes.Unauthenticated, status.Code(scan(forged)))

		// Stopping the server waits for the calls, and so for their lines.
		stop, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		require.NoError(t, srv.Shutdown(stop))
		cancel()
		<-errs

		lines := logs.rpcLines(t)
		require.Len(t, lines, 5)
		for i, want := range []struct{ op, code string }{{"kv.put", "OK"}, {"kv.scan", "OK"}, {"kv.get", "PermissionDenied"}} {
			line := lines[i]
			for field, value := range map[string]string{
				"tenant": "acme", "agent": "bot", "subject": "user:alice", "token_id": "tid-1", "issuer": "mindd",
				"block": "kv", "op": want.op, "namespace": "scratchpad", "code": want.code,
			} {
				assert.Equal(t, value, line[field], "%s: %s", want.op, field)
			}
		}
		for _, line := range lines[3:] {
			assert.Equal(t, "Unauthenticated", line["code"])
			for _, field := range []string{"tenant", "agent", "subject", "token_id", "issuer"} {
				assert.NotContains(t, line, field, "an unverified token's claims are not logged")
			}
		}

		for _, dp := range opDuration(t, reader) {
			tenant, has := dp.Attributes.Value("tenant")
			assert.Equal(t, tenantLabel, has)
			code, _ := dp.Attributes.Value("code")
			if has && code.AsString() != "Unauthenticated" {
				assert.Equal(t, "acme", tenant.AsString())
			}
			for _, never := range []attribute.Key{"agent", "subject", "token_id"} {
				assert.False(t, dp.Attributes.HasValue(never), never)
			}
			if op, _ := dp.Attributes.Value("op"); op.AsString() == "kv.scan" && code.AsString() == "OK" {
				ns, _ := dp.Attributes.Value("namespace")
				assert.Equal(t, "scratchpad", ns.AsString(), "streaming calls carry their namespace")
			}
		}
	}
}

func opDuration(t *testing.T, reader sdkmetric.Reader) []metricdata.HistogramDataPoint[float64] {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "mindd.op.duration" {
				return m.Data.(metricdata.Histogram[float64]).DataPoints
			}
		}
	}
	t.Fatal("mindd.op.duration not found")
	return nil
}
