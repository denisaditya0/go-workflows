// Package siblings renders the contract matrix: for each behaviour that has
// more than one implementation, the implementation and the test that pins it.
//
// docs/flow.md embeds the rendered table between markers. Update it with:
//
//	go run ./internal/siblings/gen
package siblings

import (
	"strings"
)

// Implementation is one implementation of a contracted behaviour and the test
// that pins it (or the exemption reason).
type Implementation struct {
	Name string
	Test string
}

// Row is one contracted behaviour.
type Row struct {
	Contract        string
	Implementations []Implementation
}

// Rows is the single source for the matrix. Adding a sibling implementation
// means adding a row here with its contract test.
var Rows = []Row{
	{
		Contract: "Package import boundaries",
		Implementations: []Implementation{
			{Name: "every package", Test: "internal/archtest TestImportBoundaries"},
		},
	},
	{
		Contract: "Workflow task claim (batch CTE, limit 1)",
		Implementations: []Implementation{
			{Name: "Postgres backend", Test: "backend/postgres Test_PostgresBackend_ClaimParity"},
		},
	},
	{
		Contract: "Activity task claim (batch CTE, limit 1)",
		Implementations: []Implementation{
			{Name: "Postgres backend", Test: "backend/postgres Test_PostgresBackend_ActivityClaimParity"},
		},
	},
	{
		Contract: "Task outcome visible to middleware",
		Implementations: []Implementation{
			{Name: "workflow worker", Test: "internal/workerengine TestWorkflowTaskWorker_MiddlewareShortCircuit"},
			{Name: "activity worker", Test: "internal/workerengine TestActivityTaskWorker_MiddlewareSeesFailure"},
		},
	},
	{
		Contract: "Client middleware coverage",
		Implementations: []Implementation{
			{Name: "create/cancel/signal/terminate/remove/remove-all", Test: "client TestClient_Middleware*"},
		},
	},
	{
		Contract: "Idle wait and retry growth",
		Implementations: []Implementation{
			{Name: "task poll loops", Test: "internal/pollwait + workerengine TestIdle*"},
			{Name: "schedule loop", Test: "internal/schedulerengine NextDue tests"},
			{Name: "listener and chain retries", Test: "internal/backoff + notify/chain tests"},
		},
	},
	{
		Contract: "Schedule firing",
		Implementations: []Implementation{
			{Name: "embedded worker loop", Test: "internal/schedulerengine TestTickFiresClaimedSchedule"},
			{Name: "standalone loop", Test: "worker TestNewSchedulerRequiresScheduleStore + schedulerengine integration"},
		},
	},
	{
		Contract: "Replay semantics (tester vs real worker)",
		Implementations: []Implementation{
			{Name: "tester and Postgres worker", Test: "tester TestTesterMatchesWorkerHistory"},
		},
	},
	{
		Contract: "Automatic deletion",
		Implementations: []Implementation{
			{Name: "retention worker", Test: "workerengine TestRetentionWorker*"},
			{Name: "single and bulk removal", Test: "backend/postgres Test_PostgresBackend_RemoveDeletesAllInstanceRows"},
		},
	},
	{
		Contract: "Metrics key contract",
		Implementations: []Implementation{
			{Name: "all emitted keys", Test: "backend/metrics/keys TestCatalogIsWellFormed"},
		},
	},
}

// Begin and End delimit the generated block in docs/flow.md.
const (
	Begin = "<!-- BEGIN SIBLING MATRIX -->"
	End   = "<!-- END SIBLING MATRIX -->"
)

// Render returns the markdown table, without the markers.
func Render() string {
	var b strings.Builder
	b.WriteString("| Contract | Implementation | Contract test |\n")
	b.WriteString("|---|---|---|\n")

	for _, row := range Rows {
		for _, impl := range row.Implementations {
			b.WriteString("| ")
			b.WriteString(escape(row.Contract))
			b.WriteString(" | ")
			b.WriteString(escape(impl.Name))
			b.WriteString(" | `")
			b.WriteString(impl.Test)
			b.WriteString("` |\n")
		}
	}

	return b.String()
}

// Replace swaps the generated block in doc for the current Render output,
// leaving everything else untouched.
func Replace(doc string) string {
	start := strings.Index(doc, Begin)
	end := strings.Index(doc, End)
	if start < 0 || end < 0 || end < start {
		return doc
	}

	return doc[:start+len(Begin)] + "\n" + Render() + doc[end:]
}

func escape(s string) string {
	return strings.ReplaceAll(s, "|", `\|`)
}
