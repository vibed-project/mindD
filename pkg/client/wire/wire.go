// Package wire holds the constants that mindd's server and its clients must
// agree on. It imports nothing, so either side can use it.
package wire

// CapabilityHeader is the gRPC metadata key that carries the capability token,
// as "Bearer <token>".
const CapabilityHeader = "x-mindd-capability"
