package main

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vibed-project/mindD/internal/config"
)

// tableConfig binds each "backend:name" pair as a semantic namespace. Nothing
// listens at the DSNs.
func tableConfig(namespaces ...string) *config.Config {
	backend := func(name, driver, dsn string) config.BackendConfig {
		return config.BackendConfig{Name: name, Driver: driver, Options: map[string]interface{}{"dsn": dsn}}
	}
	cfg := &config.Config{Backends: []config.BackendConfig{
		backend("one", "postgres", "postgres://u:secret-password@127.0.0.1:1/one"),
		backend("alias", "postgres", "postgres://u:secret-password@127.0.0.1:1/one"),
		backend("two", "postgres", "postgres://u:secret-password@127.0.0.1:1/two"),
		backend("mem", "memory", ""),
	}}
	for _, entry := range namespaces {
		b, name, _ := strings.Cut(entry, ":")
		cfg.Namespaces = append(cfg.Namespaces, config.NamespaceConfig{
			Block: "semantic", Name: name, Backend: b,
			Embedder: config.EmbedderConfig{Provider: "fake", Dimensions: 3},
		})
	}
	return cfg
}

func TestCheckSemanticTables(t *testing.T) {
	stem := strings.Repeat("x", 54)
	for name, namespaces := range map[string][]string{
		"hyphen and underscore": {"one:team-a", "one:team_a"},
		"case":                  {"one:Reports", "one:reports"},
		"cut at 63 bytes":       {"one:" + stem + "-eu", "one:" + stem + "-us"},
		"two backends, one dsn": {"one:team-a", "alias:team_a"},
		"not adjacent":          {"one:a-b", "one:other", "two:c", "one:a_b"},
	} {
		err := checkSemanticTables(tableConfig(namespaces...))
		require.Error(t, err, name)
		assert.ErrorContains(t, err, "would both use the postgres table", name)
		assert.NotContains(t, err.Error(), "secret-password", name)
	}

	for name, namespaces := range map[string][]string{
		"different tables":               {"one:team-a", "one:team-b", "one:teama"},
		"differ at character 54":         {"one:" + stem[:53] + "a", "one:" + stem[:53] + "b"},
		"separate databases":             {"one:team-a", "two:team_a"},
		"memory has no tables":           {"mem:team-a", "mem:team_a"},
		"unknown backend reported later": {"nope:team-a", "nope:team_a"},
	} {
		assert.NoError(t, checkSemanticTables(tableConfig(namespaces...)), name)
	}

	// Another block's namespace does not take a semantic table.
	cfg := tableConfig("one:team-a")
	cfg.Namespaces = append(cfg.Namespaces, config.NamespaceConfig{Block: "kv", Name: "team_a", Backend: "one"})
	assert.NoError(t, checkSemanticTables(cfg))

	missing := tableConfig("one:a")
	missing.Backends[0].Options = nil
	assert.ErrorContains(t, checkSemanticTables(missing), "dsn")
}

// Opening a namespace alters its table, so the refusal must come first. Nothing
// listens at the DSN: any attempt to open would fail with another error.
func TestBuildSemanticRegistry_RefusesBeforeOpening(t *testing.T) {
	_, err := buildSemanticRegistry(context.Background(), tableConfig("one:first", "one:team-a", "one:team_a"))
	assert.ErrorContains(t, err, `"team-a" and "team_a" would both use the postgres table "semantic_team_a"`)
}
