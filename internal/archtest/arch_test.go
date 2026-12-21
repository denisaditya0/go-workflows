// Package archtest holds architecture boundary tests: the package graph is part
// of the design, so a change that reaches "up" the stack fails here instead of
// being discovered by the next audit.
//
// The rules below are the target graph. Known violations that predate the test
// are listed in knownViolations with the change that will remove them; the test
// fails when a new violation appears (someone reached up) and when a known
// violation disappears (the list must shrink, otherwise it rots into noise).
package archtest

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
)

const modulePath = "github.com/denisaditya0/go-workflows/v2"

// rules maps an importer to the packages it may not import. A key ending in "/"
// matches the whole subtree (so "…/engine/" covers engine/history and
// engine/mock); every other key must match the importer exactly.
//
// Layering, from the bottom up:
//
//	engine/core   nouns only (a leaf; the port aliases them)
//	engine/*      port subpackages: history, payload, converter, metrics
//	engine        persistence + task-queue contract
//	workflow      authoring DSL
//	internal/     execution engines
//	client        control plane (writes)
//	worker        execution plane (pulls and runs)
//	postgres      shipped storage adapter
//	diag, dashboard  presentation
//
// Arrows point down only. Extensions (middleware/chain, middleware implementations)
// may use the control plane; nothing may import presentation, and internal engines
// may not import the control plane.
var rules = map[string][]string{
	modulePath + "/engine": {
		modulePath + "/workflow",
		modulePath + "/client",
		modulePath + "/worker",
		modulePath + "/diag",
		modulePath + "/dashboard",
	},
	modulePath + "/engine/core": {
		modulePath + "/engine",
	},
	modulePath + "/engine/": {
		modulePath + "/workflow",
		modulePath + "/client",
		modulePath + "/worker",
		modulePath + "/diag",
		modulePath + "/dashboard",
	},
	modulePath + "/postgres": {
		modulePath + "/client",
		modulePath + "/worker",
		modulePath + "/diag",
		modulePath + "/dashboard",
	},
	modulePath + "/postgres/": {
		modulePath + "/client",
		modulePath + "/worker",
		modulePath + "/diag",
		modulePath + "/dashboard",
	},
	modulePath + "/client": {
		modulePath + "/diag",
		modulePath + "/worker",
		modulePath + "/dashboard",
	},
	modulePath + "/middleware": {
		modulePath + "/client",
		modulePath + "/worker",
		modulePath + "/diag",
		modulePath + "/dashboard",
	},
	modulePath + "/diag": {
		modulePath + "/client",
		modulePath + "/worker",
		modulePath + "/dashboard",
	},
	modulePath + "/diag/": {
		modulePath + "/client",
		modulePath + "/worker",
		modulePath + "/dashboard",
	},
	modulePath + "/worker": {
		modulePath + "/diag",
		modulePath + "/dashboard",
	},
	modulePath + "/workflow": {
		modulePath + "/engine",
		modulePath + "/client",
		modulePath + "/worker",
		modulePath + "/diag",
		modulePath + "/dashboard",
	},
	modulePath + "/internal/": {
		modulePath + "/client",
		modulePath + "/worker",
		modulePath + "/diag",
		modulePath + "/dashboard",
	},
}

// exemptImporters are packages that intentionally wire the whole stack. Test
// harnesses are not part of a running deployment: they exist to drive a real
// client and worker against the backend under test.
var exemptImporters = map[string]string{
	modulePath + "/internal/backendtest": "e2e harness; starts a real client and worker by design",
}

// knownViolations are edges that exist today, keyed by "importer->imported" with
// the module path trimmed. Each entry names the change that removes it; delete
// the entry in that change. The test fails on any edge not listed here.
var knownViolations = map[string]string{}

func TestImportBoundaries(t *testing.T) {
	root := moduleRoot(t)
	pkgs := listPackages(t, root)

	var violations []string
	for _, p := range pkgs {
		if _, ok := exemptImporters[p.path]; ok {
			continue
		}

		forbidden := forbiddenImports(p.path)
		for _, imported := range p.imports {
			if !contains(forbidden, imported) {
				continue
			}

			key := short(p.path) + "->" + short(imported)
			if _, known := knownViolations[key]; !known {
				violations = append(violations, fmt.Sprintf(
					"%s imports %s at %s: %s may not import %s (see docs/flow.md)",
					key, short(imported), importLocation(root, p, imported),
					short(p.path), short(imported),
				))
			}
		}
	}

	// A known violation that no longer exists means the list is stale: the edge
	// was fixed or the rule was deleted, and the entry must go with it.
	for key := range knownViolations {
		if !hasViolation(pkgs, key) {
			violations = append(violations, fmt.Sprintf(
				"known violation %q no longer exists: remove it from knownViolations", key,
			))
		}
	}

	if len(violations) > 0 {
		sort.Strings(violations)
		t.Fatalf("import boundary violations:\n  %s", strings.Join(violations, "\n  "))
	}
}

// topLevelRoles classifies each public top-level package by role. "Public" means
// "outside internal/", but not every public package is a surface: core is shared
// vocabulary, backend is the port, and presentation/extension packages are
// optional. A new top-level package must be added here (and to the role table in
// docs/flow.md), so public API never arrives by accident.
var topLevelRoles = map[string]string{
	"activity":       "surface",
	"activitytester": "surface",
	"bench":          "tooling",
	"client":         "surface",
	"dashboard":      "adapter",
	"diag":           "adapter",
	"engine":         "contract",
	"middleware":     "contract",
	"postgres":       "adapter",
	"propagation":    "contract",
	"registry":       "contract",
	"samples":        "tooling",
	"tester":         "surface",
	"worker":         "surface",
	"workflow":       "surface",
}

// TestTopLevelPackagesAreClassified fails when a top-level package has no role, or
// when a role outlives its package, so the public surface stays a choice.
func TestTopLevelPackagesAreClassified(t *testing.T) {
	pkgs := listPackages(t, moduleRoot(t))

	seen := make(map[string]bool, len(topLevelRoles))
	var unclassified []string

	for _, p := range pkgs {
		name := strings.TrimPrefix(p.path, modulePath+"/")
		if name == p.path || strings.Contains(name, "/") {
			continue // the module root or a nested package
		}

		seen[name] = true
		if _, ok := topLevelRoles[name]; !ok {
			unclassified = append(unclassified, name)
		}
	}

	for name := range topLevelRoles {
		if !seen[name] {
			unclassified = append(unclassified, name+" (role listed but package not found)")
		}
	}

	if len(unclassified) > 0 {
		sort.Strings(unclassified)
		t.Fatalf("top-level packages need a role in internal/archtest and docs/flow.md:\n  %s",
			strings.Join(unclassified, "\n  "))
	}
}

func forbiddenImports(importer string) []string {
	if list, ok := rules[importer]; ok {
		return list
	}

	for prefix, list := range rules {
		if strings.HasSuffix(prefix, "/") && strings.HasPrefix(importer, prefix) {
			return list
		}
	}

	return nil
}

type listedPackage struct {
	dir     string
	path    string
	goFiles []string
	imports []string
}

func listPackages(t *testing.T, root string) []listedPackage {
	t.Helper()

	const format = `{{.Dir}}` + "\t" + `{{.ImportPath}}` + "\t" + `{{join .GoFiles ","}}` + "\t" + `{{join .Imports ","}}`

	cmd := exec.Command("go", "list", "-f", format, "./...")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list ./...: %v", err)
	}

	var pkgs = make([]listedPackage, 0, strings.Count(string(out), "\n")+1)
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Split(line, "\t")
		if len(fields) != 4 {
			continue
		}

		p := listedPackage{dir: fields[0], path: fields[1]}
		if fields[2] != "" {
			p.goFiles = strings.Split(fields[2], ",")
		}
		if fields[3] != "" {
			p.imports = strings.Split(fields[3], ",")
		}

		pkgs = append(pkgs, p)
	}

	return pkgs
}

// importLocation returns file:line of the import so the failure names the place
// to look, not just the packages.
func importLocation(root string, p listedPackage, imported string) string {
	needle := `"` + imported + `"`

	for _, name := range p.goFiles {
		data, err := os.ReadFile(filepath.Join(p.dir, name))
		if err != nil {
			continue
		}

		for i, line := range strings.Split(string(data), "\n") {
			if strings.Contains(line, needle) {
				rel, err := filepath.Rel(root, filepath.Join(p.dir, name))
				if err != nil {
					rel = filepath.Join(p.dir, name)
				}

				return fmt.Sprintf("%s:%d", filepath.ToSlash(rel), i+1)
			}
		}
	}

	return short(p.path)
}

func hasViolation(pkgs []listedPackage, key string) bool {
	parts := strings.SplitN(key, "->", 2)
	if len(parts) != 2 {
		return false
	}

	from, to := modulePath+"/"+parts[0], modulePath+"/"+parts[1]
	for _, p := range pkgs {
		if p.path != from {
			continue
		}

		for _, imported := range p.imports {
			if imported == to {
				return true
			}
		}
	}

	return false
}

func moduleRoot(t *testing.T) string {
	t.Helper()

	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate the test file")
	}

	return filepath.Dir(filepath.Dir(filepath.Dir(file)))
}

func short(path string) string {
	return strings.TrimPrefix(path, modulePath+"/")
}

func contains(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}

	return false
}
