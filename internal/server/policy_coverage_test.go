package server

import (
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/admin"
	"github.com/vibed-project/mindD/internal/artifact"
	"github.com/vibed-project/mindD/internal/auth"
	"github.com/vibed-project/mindD/internal/config"
	"github.com/vibed-project/mindD/internal/episodic"
	"github.com/vibed-project/mindD/internal/graph"
	"github.com/vibed-project/mindD/internal/interceptor"
	"github.com/vibed-project/mindD/internal/kv"
	"github.com/vibed-project/mindD/internal/lease"
	"github.com/vibed-project/mindD/internal/semantic"
)

// policyExempt lists the methods that may run without a policy decision.
// Adding to it is a security decision: the value says why.
var policyExempt = map[string]string{
	"/mindd.admin.v1.Admin/WhoAmI": "returns only the caller's own verified claims",
}

// policyExemptPrefixes covers the gRPC infrastructure services, which also
// skip authentication.
var policyExemptPrefixes = []string{"/grpc.health.", "/grpc.reflection."}

// The policy interceptors pass any method without a mapping straight through, so
// a forgotten entry is a silent policy bypass.
func TestEveryRegisteredMethodHasAPolicyMapping(t *testing.T) {
	verifier := struct{ auth.TokenVerifier }{}
	deps := Deps{
		Logger:   slog.New(slog.DiscardHandler),
		Verifier: verifier,
		KV:       kv.NewRegistry(),
		Episodic: episodic.NewRegistry(),
		Semantic: semantic.NewRegistry(),
		Artifact: artifact.NewRegistry(),
		Lease:    lease.NewRegistry(),
		Graph:    graph.NewRegistry(),
		Admin:    admin.NewService(&config.Config{}, verifier, nil, "", ""),
		// Not a service; set so that the check below passes it.
		SPIFFE: &SPIFFE{},
	}

	// A service is registered only when its dependency is set, so a new one that
	// is left out above would never be checked.
	v := reflect.ValueOf(deps)
	for i := range v.NumField() {
		if f := v.Field(i); f.Kind() == reflect.Pointer {
			require.Falsef(t, f.IsNil(), "set Deps.%s in this test", v.Type().Field(i).Name)
		}
	}

	srv, err := New(config.ServerConfig{}, deps)
	require.NoError(t, err)

	registered := map[string]bool{}
	for service, info := range srv.grpcSrv.GetServiceInfo() {
		for _, m := range info.Methods {
			registered["/"+service+"/"+m.Name] = true
		}
	}

	for method := range registered {
		_, exempt := policyExempt[method]
		for _, p := range policyExemptPrefixes {
			exempt = exempt || strings.HasPrefix(method, p)
		}
		mapped := interceptor.HasPolicyMapping(method)
		assert.Falsef(t, !mapped && !exempt,
			"%s bypasses policy: add it to methodToOp in internal/interceptor/policy.go", method)
		assert.Falsef(t, mapped && exempt, "%s is both mapped and exempt", method)
	}

	// The reverse direction catches entries left behind by a rename.
	for _, method := range interceptor.MappedMethods() {
		assert.Truef(t, registered[method], "methodToOp names %s, which no service registers", method)
	}
	for method := range policyExempt {
		assert.Truef(t, registered[method], "policyExempt names %s, which no service registers", method)
	}
}
