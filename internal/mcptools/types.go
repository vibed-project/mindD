package mcptools

// Tool inputs. The jsonschema tags become each tool's input schema.

// KVGetInput is kv_get's input.
type KVGetInput struct {
	Namespace string `json:"namespace" jsonschema:"the kv namespace"`
	Key       string `json:"key" jsonschema:"the key to fetch"`
}

// KVPutInput is kv_put's input.
type KVPutInput struct {
	Namespace  string `json:"namespace" jsonschema:"the kv namespace"`
	Key        string `json:"key" jsonschema:"the key to write"`
	Value      string `json:"value" jsonschema:"the value to store"`
	TTLSeconds int    `json:"ttl_seconds,omitempty" jsonschema:"optional time-to-live in seconds (0 = no expiry)"`
}

// SemanticSearchInput is semantic_search's input.
type SemanticSearchInput struct {
	Namespace string `json:"namespace" jsonschema:"the semantic namespace"`
	Query     string `json:"query" jsonschema:"natural-language query text"`
	TopK      int    `json:"top_k,omitempty" jsonschema:"number of hits to return (default 10)"`
}

// SemanticUpsertInput is semantic_upsert's input.
type SemanticUpsertInput struct {
	Namespace string `json:"namespace" jsonschema:"the semantic namespace"`
	ID        string `json:"id,omitempty" jsonschema:"optional record id (server assigns one if empty)"`
	Content   string `json:"content" jsonschema:"the text to embed and store"`
}

// EpisodicAppendInput is episodic_append's input.
type EpisodicAppendInput struct {
	Namespace string `json:"namespace" jsonschema:"the episodic namespace"`
	Type      string `json:"type" jsonschema:"event type, e.g. message / tool_call / observation"`
	Payload   string `json:"payload,omitempty" jsonschema:"event body"`
	Role      string `json:"role,omitempty" jsonschema:"speaker/actor, e.g. user / assistant / tool"`
	SessionID string `json:"session_id,omitempty" jsonschema:"conversation grouping key"`
}

// EpisodicRangeInput is episodic_range's input.
type EpisodicRangeInput struct {
	Namespace   string `json:"namespace" jsonschema:"the episodic namespace"`
	AfterCursor uint64 `json:"after_cursor,omitempty" jsonschema:"exclusive lower bound; 0 = from the start"`
	Limit       int    `json:"limit,omitempty" jsonschema:"max events to return (0 = unbounded)"`
	SessionID   string `json:"session_id,omitempty" jsonschema:"filter to one conversation"`
	Role        string `json:"role,omitempty" jsonschema:"filter by speaker/actor"`
	Type        string `json:"type,omitempty" jsonschema:"filter by event type"`
}

// GraphNeighborsInput is graph_neighbors' input.
type GraphNeighborsInput struct {
	Namespace string   `json:"namespace" jsonschema:"the graph namespace"`
	NodeID    string   `json:"node_id" jsonschema:"the node to expand from"`
	EdgeTypes []string `json:"edge_types,omitempty" jsonschema:"restrict to these edge types"`
	Limit     int      `json:"limit,omitempty" jsonschema:"max neighbors (0 = server default)"`
}

// GraphTraverseInput is graph_traverse's input.
type GraphTraverseInput struct {
	Namespace string `json:"namespace" jsonschema:"the graph namespace"`
	StartID   string `json:"start_id" jsonschema:"the node to start from"`
	Depth     int    `json:"depth,omitempty" jsonschema:"max hops (0 = server default; hard-capped server-side)"`
	MaxNodes  int    `json:"max_nodes,omitempty" jsonschema:"max nodes to visit (0 = server default)"`
}

// Tool outputs. Each is an object, as MCP requires of structured content, and
// its schema is the tool's output schema.

// KVGetOutput is kv_get's output.
type KVGetOutput struct {
	Found   bool   `json:"found" jsonschema:"whether the key holds a value"`
	Value   string `json:"value,omitempty" jsonschema:"the value, when found"`
	Version uint64 `json:"version,omitempty" jsonschema:"the value's version, when found"`
}

// KVPutOutput is kv_put's output.
type KVPutOutput struct {
	Version uint64 `json:"version" jsonschema:"the version written"`
}

// SemanticSearchOutput is semantic_search's output.
type SemanticSearchOutput struct {
	Hits []Hit `json:"hits" jsonschema:"matching records, best first"`
}

// Hit is one search result.
type Hit struct {
	ID      string  `json:"id"`
	Score   float32 `json:"score"`
	Content string  `json:"content,omitempty"`
}

// SemanticUpsertOutput is semantic_upsert's output.
type SemanticUpsertOutput struct {
	IDs []string `json:"ids" jsonschema:"the ids stored"`
}

// EpisodicAppendOutput is episodic_append's output.
type EpisodicAppendOutput struct {
	Cursor uint64 `json:"cursor" jsonschema:"the appended event's cursor"`
}

// EpisodicRangeOutput is episodic_range's output.
type EpisodicRangeOutput struct {
	Events []Event `json:"events" jsonschema:"the events, in cursor order"`
}

// Event is one episodic event.
type Event struct {
	Cursor    uint64 `json:"cursor"`
	Type      string `json:"type"`
	Role      string `json:"role,omitempty"`
	SessionID string `json:"session_id,omitempty"`
	Payload   string `json:"payload,omitempty"`
}

// Subgraph is graph_neighbors' and graph_traverse's output.
type Subgraph struct {
	Nodes []Node `json:"nodes"`
	Edges []Edge `json:"edges"`
}

// Node is one graph node.
type Node struct {
	ID     string   `json:"id"`
	Labels []string `json:"labels,omitempty"`
}

// Edge is one graph edge.
type Edge struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	From string `json:"from"`
	To   string `json:"to"`
}
