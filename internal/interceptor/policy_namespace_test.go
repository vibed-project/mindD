package interceptor

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	_ "github.com/vibed-project/mindD/gen/mindd/admin/v1"
	_ "github.com/vibed-project/mindD/gen/mindd/episodic/v1"
	_ "github.com/vibed-project/mindD/gen/mindd/graph/v1"
	_ "github.com/vibed-project/mindD/gen/mindd/kv/v1"
	_ "github.com/vibed-project/mindD/gen/mindd/lease/v1"
	_ "github.com/vibed-project/mindD/gen/mindd/semantic/v1"
)

// namesNoNamespace lists the mapped methods that work across namespaces.
var namesNoNamespace = map[string]bool{"/mindd.admin.v1.Admin/ListNamespaces": true}

// A rule that matches on namespace silently skips a method whose request hides
// its namespace from namespaceFromRequest, so every mapped method's real
// request type is checked, not a stand-in.
func TestPolicySeesTheNamespaceOfEveryMethod(t *testing.T) {
	for method := range methodToOp {
		service, name, ok := strings.Cut(strings.TrimPrefix(method, "/"), "/")
		require.True(t, ok, method)
		d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(service))
		require.NoError(t, err)
		input := d.(protoreflect.ServiceDescriptor).Methods().ByName(protoreflect.Name(name)).Input()
		mt, err := protoregistry.GlobalTypes.FindMessageByName(input.FullName())
		require.NoError(t, err)

		msg := mt.New()
		found := setNamespace(msg, "target")
		if namesNoNamespace[method] {
			assert.False(t, found, "%s names a namespace: remove it from namesNoNamespace", method)
			continue
		}
		if assert.True(t, found, "%s has no namespace field: policy rules cannot match on it", method) {
			assert.Equal(t, "target", namespaceFromRequest(msg.Interface()), method)
		}
	}
}

// setNamespace sets the namespace field of m, or of a message directly in it.
func setNamespace(m protoreflect.Message, ns string) bool {
	fields := m.Descriptor().Fields()
	if f := fields.ByName("namespace"); f != nil {
		m.Set(f, protoreflect.ValueOfString(ns))
		return true
	}
	for i := range fields.Len() {
		f := fields.Get(i)
		if f.Message() == nil || f.IsList() || f.IsMap() {
			continue
		}
		if nested := f.Message().Fields().ByName("namespace"); nested != nil {
			m.Mutable(f).Message().Set(nested, protoreflect.ValueOfString(ns))
			return true
		}
	}
	return false
}
