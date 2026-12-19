// Command releasenotes scaffolds docs/release-notes/<tag>.md from the commits
// in that release, following docs/release-notes/TEMPLATE.md.
//
// Usage:
//
//	make notes TAG=v1.28.0
//	go run ./scripts/releasenotes -tag=v1.28.0 -force
//
// The tag does not have to exist yet: when it is missing, the commit range ends
// at HEAD, so notes can be drafted before the release is tagged.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

const (
	commitURL = "https://github.com/denisaditya0/go-workflows/commit/"
	notesDir  = "docs/release-notes"
)

// sectionOrder is the order sections appear in the generated file, which is the
// order fixed by the template.
var sectionOrder = []string{"Added", "Changed", "Fixed", "Internal"}

type commit struct {
	sha     string
	subject string
}

func main() {
	tag := flag.String("tag", "", "release tag, e.g. v1.28.0 (required)")
	out := flag.String("out", "", "output file (default "+notesDir+"/<tag>.md)")
	force := flag.Bool("force", false, "overwrite an existing notes file")
	flag.Parse()

	if err := run(*tag, *out, *force); err != nil {
		fmt.Fprintln(os.Stderr, "releasenotes:", err)
		os.Exit(1)
	}
}

func run(tag, out string, force bool) error {
	if tag == "" {
		return errors.New("missing -tag (example: make notes TAG=v1.28.0)")
	}
	if out == "" {
		out = fmt.Sprintf("%s/%s.md", notesDir, tag)
	}
	if _, err := os.Stat(out); err == nil && !force {
		return fmt.Errorf("%s already exists (use -force to overwrite)", out)
	}

	end, prev, err := rangeFor(tag)
	if err != nil {
		return err
	}
	commits, err := logRange(prev, end)
	if err != nil {
		return err
	}
	if len(commits) == 0 {
		return fmt.Errorf("no commits in range %s..%s", prev, end)
	}

	if err := os.MkdirAll(notesDir, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(out, []byte(render(commits)), 0o644); err != nil {
		return err
	}
	fmt.Printf("wrote %s (%d commits from %s..%s)\n", out, len(commits), prev, end)
	fmt.Println("fill in the TODO lines, then: make release TAG=" + tag + " NOTES=" + out)
	return nil
}

// rangeFor returns the range end (the tag, or HEAD when the tag does not exist
// yet) and the previous tag used as the range start.
func rangeFor(tag string) (end, prev string, err error) {
	end = tag
	if _, err := git("rev-parse", "-q", "--verify", "refs/tags/"+tag); err != nil {
		end = "HEAD"
	}
	prev, err = git("describe", "--tags", "--abbrev=0", end+"^")
	if err != nil {
		// First tagged release: fall back to the root commit.
		prev, err = git("rev-list", "--max-parents=0", end)
		if err != nil {
			return "", "", err
		}
	}
	return end, prev, nil
}

func logRange(prev, end string) ([]commit, error) {
	raw, err := git("log", "--no-merges", "--format=%h%x1f%s", prev+".."+end)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(raw, "\n")
	commits := make([]commit, 0, len(lines))
	for _, line := range lines {
		sha, subject, ok := strings.Cut(line, "\x1f")
		if !ok {
			continue
		}
		commits = append(commits, commit{sha: sha, subject: strings.TrimSuffix(subject, ".")})
	}
	return commits, nil
}

func render(commits []commit) string {
	bySection := map[string][]commit{}
	for _, c := range commits {
		section, subject := classify(c.subject)
		bySection[section] = append(bySection[section], commit{sha: c.sha, subject: subject})
	}

	var b strings.Builder
	b.WriteString("_What changed and why (one or two sentences).\n")
	for _, section := range sectionOrder {
		entries := bySection[section]
		if len(entries) == 0 {
			continue
		}
		fmt.Fprintf(&b, "\n## %s\n\n", section)
		for _, c := range entries {
			fmt.Fprintf(&b, "- **TODO** — %s. ([`%s`](%s%s))\n", c.subject, c.sha, commitURL, c.sha)
		}
	}
	return b.String()
}

// classify maps a commit subject to a template section and returns the subject
// as it should appear in a bullet. A conventional-commit type prefix (feat,
// fix, chore, ...) is dropped because the section already carries that; a scope
// prefix such as worker: or backend: is kept because it is informative.
func classify(subject string) (section, text string) {
	scope, rest, found := strings.Cut(subject, ":")
	if found && isKnownType(scope) {
		if s, ok := typeSections[strings.ToLower(strings.TrimSpace(scope))]; ok {
			return s, strings.TrimSpace(rest)
		}
	}
	return sectionForVerb(restOrSelf(found, rest, subject)), subject
}

func restOrSelf(found bool, rest, whole string) string {
	if found {
		return strings.TrimSpace(rest)
	}
	return whole
}

func isKnownType(scope string) bool {
	_, ok := typeSections[strings.ToLower(strings.TrimSpace(scope))]
	return ok
}

var typeSections = map[string]string{
	"feat":     "Added",
	"feature":  "Added",
	"fix":      "Fixed",
	"revert":   "Fixed",
	"perf":     "Changed",
	"change":   "Changed",
	"changed":  "Changed",
	"docs":     "Internal",
	"doc":      "Internal",
	"refactor": "Internal",
	"test":     "Internal",
	"tests":    "Internal",
	"build":    "Internal",
	"ci":       "Internal",
	"chore":    "Internal",
	"style":    "Internal",
	"lint":     "Internal",
}

// sectionForVerb classifies an unprefixed subject by its leading verb.
func sectionForVerb(subject string) string {
	verb, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(subject)), " ")
	switch verb {
	case "add", "adds", "introduce", "implement", "support", "allow", "expose", "enable":
		return "Added"
	case "fix", "fixes", "correct", "prevent", "avoid", "guard", "handle", "repair":
		return "Fixed"
	case "refactor", "simplify", "move", "rename", "clean", "tidy", "format", "reformat", "bump", "upgrade":
		return "Internal"
	default:
		return "Changed"
	}
}

func git(args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	out, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return "", fmt.Errorf("git %s: %s", strings.Join(args, " "), strings.TrimSpace(string(exit.Stderr)))
		}
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}
