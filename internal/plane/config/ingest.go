package config

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"
)

// Ingest is the configuration of mindd-ingest (ingest.yaml).
type Ingest struct {
	Mindd         Mindd         `yaml:"mindd"`
	State         State         `yaml:"state"`
	Observability Observability `yaml:"observability"`
	Listen        IngestListen  `yaml:"listen"`
	Sources       []Source      `yaml:"sources"`
}

// IngestListen is where mindd-ingest receives pushes (connector push). With
// no HTTP address it serves none, and a push source is refused at start.
type IngestListen struct {
	HTTP string    `yaml:"http"`
	TLS  ServerTLS `yaml:"tls"`
}

// State names the namespaces in mindd where the pipeline keeps what it needs
// to resume: cursors and per-item state in a kv namespace, one lock per source
// in a lease namespace, and the audit trail in an episodic namespace.
type State struct {
	KV    string `yaml:"kv"`
	Lease string `yaml:"lease"`
	Audit string `yaml:"audit"`
}

// Source is one place documents come from and where they go.
type Source struct {
	// Name identifies the source in ids, state and metrics. Lower-case letters,
	// digits, "-" and "_", at most 32.
	Name string `yaml:"name"`
	// Connector names a registered connector; Options are its settings.
	Connector string         `yaml:"connector"`
	Options   map[string]any `yaml:"options"`
	// Interval is how long `run` waits between syncs of this source.
	Interval Duration `yaml:"interval"`
	Pipeline Pipeline `yaml:"pipeline"`
	Targets  Targets  `yaml:"targets"`
	// OnDelete is "invalidate" (default) or "purge", which removes records and
	// raw artifacts for good, for erasure requests.
	OnDelete string `yaml:"on_delete"`
	Limits   Limits `yaml:"limits"`
}

// Pipeline names a registered extractor and shaper pair.
type Pipeline struct {
	Name    string         `yaml:"name"`
	Options map[string]any `yaml:"options"`
}

// Targets are the namespaces a source writes to. Graph may be left out if the
// pipeline makes no graph.
type Targets struct {
	Artifact string `yaml:"artifact"`
	Semantic string `yaml:"semantic"`
	Graph    string `yaml:"graph"`
}

// Limits bound what one item and one run may cost. Zero takes the default.
type Limits struct {
	MaxItemBytes     int64    `yaml:"max_item_bytes"`
	MaxChunksPerItem int      `yaml:"max_chunks_per_item"`
	MaxItemsPerRun   int      `yaml:"max_items_per_run"`
	MaxAttempts      int      `yaml:"max_attempts"`
	Workers          int      `yaml:"workers"`
	LeaseTTL         Duration `yaml:"lease_ttl"`
}

// DefaultInterval is used when a source sets none.
const DefaultInterval = Duration(5 * time.Minute)

var nameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

// LoadIngest reads and validates an ingest.yaml.
func LoadIngest(path string) (*Ingest, error) {
	data, err := os.ReadFile(path) //nolint:gosec // the operator names this file
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var c Ingest
	if err := decode(data, &c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	c.applyDefaults()
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &c, nil
}

func (c *Ingest) applyDefaults() {
	for i := range c.Sources {
		if c.Sources[i].Interval == 0 {
			c.Sources[i].Interval = DefaultInterval
		}
	}
}

// Validate reports every problem it finds, not only the first.
func (c *Ingest) Validate() error {
	var errs []error
	if err := c.Mindd.Validate(); err != nil {
		errs = append(errs, err)
	}
	for field, v := range map[string]string{"state.kv": c.State.KV, "state.lease": c.State.Lease, "state.audit": c.State.Audit} {
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is required", field))
		}
	}
	if len(c.Sources) == 0 {
		errs = append(errs, errors.New("sources: at least one source is required"))
	}
	if (c.Listen.TLS.CertFile == "") != (c.Listen.TLS.KeyFile == "") {
		errs = append(errs, errors.New("listen.tls: cert_file and key_file go together"))
	}
	if c.Listen.TLS.CertFile != "" && c.Listen.HTTP == "" {
		errs = append(errs, errors.New("listen.tls is set but listen.http is not"))
	}
	seen := map[string]bool{}
	for i, s := range c.Sources {
		where := fmt.Sprintf("sources[%d]", i)
		if s.Name != "" {
			where += " (" + s.Name + ")"
		}
		fail := func(format string, a ...any) { errs = append(errs, fmt.Errorf(where+": "+format, a...)) }
		switch {
		case !nameRE.MatchString(s.Name):
			fail("name %q must match %s", s.Name, nameRE)
		case seen[s.Name]:
			fail("name is used by another source")
		}
		seen[s.Name] = true
		if s.Connector == "" {
			fail("connector is required")
		}
		if s.Pipeline.Name == "" {
			fail("pipeline.name is required")
		}
		if s.Targets.Artifact == "" || s.Targets.Semantic == "" {
			fail("targets.artifact and targets.semantic are required")
		}
		if s.Interval < 0 {
			fail("interval must be positive")
		}
		switch s.OnDelete {
		case "", "invalidate", "purge":
		default:
			fail("on_delete must be invalidate or purge, got %q", s.OnDelete)
		}
		l := s.Limits
		if l.MaxItemBytes < 0 || l.MaxChunksPerItem < 0 || l.MaxItemsPerRun < 0 || l.MaxAttempts < 0 || l.Workers < 0 || l.LeaseTTL < 0 {
			fail("limits must not be negative")
		}
		if strings.ContainsAny(s.Targets.Artifact+s.Targets.Semantic+s.Targets.Graph, " \t\n") {
			fail("target namespaces must not contain whitespace")
		}
	}
	return errors.Join(errs...)
}

// Source returns the source with the given name.
func (c *Ingest) Source(name string) (Source, bool) {
	for _, s := range c.Sources {
		if s.Name == name {
			return s, true
		}
	}
	return Source{}, false
}
