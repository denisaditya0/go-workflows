package core

// WorkflowMetadata is the per-instance key/value metadata carried in the
// workflow-started event. It is a domain noun, so it lives in core where both
// the backend and the authoring API can reference it without importing each
// other.
type WorkflowMetadata map[string]string

func (m WorkflowMetadata) Get(key string) string {
	return m[key]
}

func (m WorkflowMetadata) Set(key string, value string) {
	m[key] = value
}

func (m WorkflowMetadata) Keys() []string {
	r := make([]string, 0, len(m))

	for k := range m {
		r = append(r, k)
	}

	return r
}
