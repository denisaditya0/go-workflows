package diag

// MaxPageSize bounds how many workflow instances a single diag list request may
// return. List queries are keyset-paginated; without a ceiling a caller could ask
// for an arbitrarily large page and force the backend to materialize the whole
// table in one response.
const MaxPageSize = 200

// ClampPageSize normalizes a caller-provided page size. Values <= 0 fall back to
// def (which must be positive) and values above MaxPageSize are capped.
func ClampPageSize(n, def int) int {
	if n <= 0 {
		n = def
	}
	if n > MaxPageSize {
		n = MaxPageSize
	}
	return n
}
