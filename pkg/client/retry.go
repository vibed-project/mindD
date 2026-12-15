package client

import "encoding/json"

// readMethods lists, by service, the RPCs that are safe to send again. A test
// holds this list equal to the methods the server classes as reads, plus the
// reads that are exempt from policy.
var readMethods = map[string][]string{
	"mindd.admin.v1.Admin":       {"ListNamespaces", "WhoAmI"},
	"mindd.artifact.v1.Artifact": {"Get", "Stat", "List"},
	"mindd.episodic.v1.Episodic": {"Range", "Tail"},
	"mindd.graph.v1.Graph":       {"GetNode", "Neighbors", "Traverse", "ListDerived"},
	"mindd.kv.v1.KV":             {"Get", "MultiGet", "Scan"},
	"mindd.lease.v1.Lease":       {"Inspect", "List"},
	"mindd.semantic.v1.Semantic": {"Search", "Get", "MultiGet", "Scan", "ListDerived"},
}

// retryServiceConfig builds the gRPC service config that retries readMethods on
// Unavailable. gRPC retries a stream only while it has received nothing, so a
// retry cannot repeat items a caller has already seen.
func retryServiceConfig() (string, error) {
	type name struct {
		Service string `json:"service"`
		Method  string `json:"method"`
	}
	var names []name
	for service, methods := range readMethods {
		for _, m := range methods {
			names = append(names, name{Service: service, Method: m})
		}
	}
	cfg := map[string]any{
		"methodConfig": []any{map[string]any{
			"name": names,
			"retryPolicy": map[string]any{
				"maxAttempts":          4,
				"initialBackoff":       "0.1s",
				"maxBackoff":           "2s",
				"backoffMultiplier":    2,
				"retryableStatusCodes": []string{"UNAVAILABLE"},
			},
		}},
	}
	b, err := json.Marshal(cfg)
	return string(b), err
}
