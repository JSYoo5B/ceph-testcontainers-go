package workflowcheck_test

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// The documented cache-mode values and what a token of each can do. Any
// other value, an expression included, is refused.
var cacheModes = map[string]struct{ restore, save bool }{
	"read":       {restore: true},
	"write":      {restore: true, save: true},
	"write-only": {save: true},
	"none":       {},
}

// Refs that name the commit the workflow file itself comes from, or the
// default branch it is trusted from. Any other checkout or ref input selects
// a revision independently of the workflow revision.
var workflowRevisionRefs = map[string]bool{
	"":                           true,
	"${{ github.sha }}":          true,
	"${{ github.workflow_sha }}": true,
	"${{ github.event.repository.default_branch }}": true,
}

// The ref input a reusable workflow checks out. Its callers carry the cache
// restriction for it.
const reusableRefInput = "${{ inputs.ref }}"

type cacheWorkflow struct {
	On        yaml.Node `yaml:"on"`
	CacheMode any       `yaml:"cache-mode"`
	Jobs      map[string]struct {
		Uses      string
		CacheMode any `yaml:"cache-mode"`
		With      map[string]any
		Steps     []struct {
			Uses string
			With map[string]any
		}
	}
}

// reusable reports whether the workflow can be called by another one.
func (w cacheWorkflow) reusable() bool {
	switch w.On.Kind {
	case yaml.ScalarNode:
		return w.On.Value == "workflow_call"
	case yaml.SequenceNode:
		return slices.ContainsFunc(w.On.Content, func(n *yaml.Node) bool { return n.Value == "workflow_call" })
	case yaml.MappingNode:
		for i := 0; i < len(w.On.Content); i += 2 {
			if w.On.Content[i].Value == "workflow_call" {
				return true
			}
		}
	}
	return false
}

// cacheMode returns a declared mode ("" when none is declared) or an error
// for a value that is not one of the documented modes.
func cacheMode(value any) (string, error) {
	if value == nil {
		return "", nil
	}
	mode, ok := value.(string)
	if _, known := cacheModes[mode]; !ok || !known {
		return "", fmt.Errorf("cache-mode %v is not one of read, write, write-only or none", value)
	}
	return mode, nil
}

// refValue renders an input or checkout ref; a missing ref is "".
func refValue(value any) string {
	if value == nil {
		return ""
	}
	if text, ok := value.(string); ok {
		return strings.TrimSpace(text)
	}
	return fmt.Sprint(value)
}

// narrows reports whether every capability of mode is within limit.
func narrows(mode, limit string) bool {
	m, l := cacheModes[mode], cacheModes[limit]
	return (!m.restore || l.restore) && (!m.save || l.save)
}

// cachePolicyViolations checks the cache token boundary of a set of workflow
// files, keyed by file name:
//
//   - a job that checks out an independently selected revision declares
//     cache-mode read or none, at job or workflow level;
//   - a job that passes such a revision as the ref input of a reusable
//     workflow caps the call the same way, whatever save_caches says;
//   - a capped call never reaches a called job that declares more than the
//     cap, which GitHub refuses to start;
//   - a reusable workflow's checkout of its own ref input is left to the
//     callers above.
//
// The jobs that run the workflow revision keep the trigger's default, so
// trusted producers still save.
func cachePolicyViolations(files map[string][]byte) ([]string, error) {
	workflows := map[string]cacheWorkflow{}
	for name, data := range files {
		var workflow cacheWorkflow
		if err := yaml.Unmarshal(data, &workflow); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		workflows[name] = workflow
	}
	var violations []string
	report := func(format string, args ...any) { violations = append(violations, fmt.Sprintf(format, args...)) }
	declared := func(workflow cacheWorkflow, value any) (string, error) {
		mode, err := cacheMode(value)
		if err != nil || mode != "" {
			return mode, err
		}
		return cacheMode(workflow.CacheMode)
	}
	for name, workflow := range workflows {
		if _, err := cacheMode(workflow.CacheMode); err != nil {
			report("%s: %v", name, err)
		}
		for id, job := range workflow.Jobs {
			mode, err := declared(workflow, job.CacheMode)
			if err != nil {
				report("%s/%s: %v", name, id, err)
				continue
			}
			readOnly := mode == "read" || mode == "none"
			if strings.HasPrefix(job.Uses, "./.github/workflows/") {
				ref := refValue(job.With["ref"])
				if !workflowRevisionRefs[ref] && !readOnly {
					report("%s/%s passes ref %q to %s without cache-mode read", name, id, ref, job.Uses)
				}
				if mode == "" {
					continue
				}
				callee, ok := workflows[path.Base(job.Uses)]
				if !ok {
					report("%s/%s caps an unknown workflow %s", name, id, job.Uses)
					continue
				}
				for calleeID, calleeJob := range callee.Jobs {
					calleeMode, err := declared(callee, calleeJob.CacheMode)
					if err == nil && calleeMode != "" && !narrows(calleeMode, mode) {
						report("%s/%s caps %s at %s, but its job %s declares %s", name, id, job.Uses, mode, calleeID, calleeMode)
					}
				}
				continue
			}
			for _, step := range job.Steps {
				if !strings.HasPrefix(step.Uses, "actions/checkout@") {
					continue
				}
				ref := refValue(step.With["ref"])
				if workflowRevisionRefs[ref] || readOnly || (workflow.reusable() && ref == reusableRefInput) {
					continue
				}
				report("%s/%s checks out %q without cache-mode read or none", name, id, ref)
			}
		}
	}
	slices.Sort(violations)
	return violations, nil
}

func repositoryWorkflows(t *testing.T) map[string][]byte {
	t.Helper()
	dir := filepath.Join("..", "..", "..", ".github", "workflows")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{}
	for _, entry := range entries {
		if ext := filepath.Ext(entry.Name()); ext != ".yml" && ext != ".yaml" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		files[entry.Name()] = data
	}
	return files
}

// jobCacheMode returns a job's own cache-mode, or "" when it declares none.
func jobCacheMode(t *testing.T, files map[string][]byte, name, id string) string {
	t.Helper()
	var workflow cacheWorkflow
	if err := yaml.Unmarshal(files[name], &workflow); err != nil {
		t.Fatal(err)
	}
	job, ok := workflow.Jobs[id]
	if !ok {
		t.Fatalf("%s has no job %s", name, id)
	}
	mode, err := cacheMode(job.CacheMode)
	if err != nil {
		t.Fatal(err)
	}
	return mode
}

// The jobs that run a revision selected independently of the workflow
// revision, and the runtime consumer, each carry their own read-only cap.
var selectedSourceJobs = []string{
	"short.yml/selected-scenarios",
	"arm64.yml/selected-scenarios",
	"periodic.yml/sample-plan",
	"periodic.yml/sample",
	"periodic.yml/selected-representative",
	"periodic.yml/selected-storage",
	"ci-command.yml/validate",
	"ci-command.yml/runtime",
	"tagged-runtime.yml/runtime",
}

func TestCacheTokenPolicy(t *testing.T) {
	files := repositoryWorkflows(t)
	violations, err := cachePolicyViolations(files)
	if err != nil {
		t.Fatal(err)
	}
	for _, violation := range violations {
		t.Error(violation)
	}
	for _, job := range selectedSourceJobs {
		name, id, _ := strings.Cut(job, "/")
		if mode := jobCacheMode(t, files, name, id); mode != "read" {
			t.Errorf("%s: cache-mode %q, want read", job, mode)
		}
	}
	// The intentional producers keep the trigger's default: Plan of a
	// caller that runs the workflow revision, and the default-branch
	// vulnerability scan.
	for _, job := range []string{"tagged-runtime.yml/plan", "short.yml/scenarios", "arm64.yml/scenarios",
		"periodic.yml/representative", "periodic.yml/storage", "code.yml/vulncheck"} {
		name, id, _ := strings.Cut(job, "/")
		if mode := jobCacheMode(t, files, name, id); mode != "" {
			t.Errorf("%s: cache-mode %q, want the trigger's default", job, mode)
		}
	}
	for name, data := range files {
		var workflow cacheWorkflow
		if err := yaml.Unmarshal(data, &workflow); err != nil {
			t.Fatal(err)
		}
		if workflow.CacheMode != nil {
			t.Errorf("%s: a workflow-level cache-mode would also limit its trusted producers", name)
		}
	}
}

// withoutJobCacheMode removes one job's cache-mode and keeps every other
// key, save_caches included.
func withoutJobCacheMode(t *testing.T, data []byte, id string) []byte {
	t.Helper()
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil {
		t.Fatal(err)
	}
	mapping := func(node *yaml.Node, key string) *yaml.Node {
		for i := 0; i < len(node.Content); i += 2 {
			if node.Content[i].Value == key {
				return node.Content[i+1]
			}
		}
		t.Fatalf("no key %s", key)
		return nil
	}
	job := mapping(mapping(document.Content[0], "jobs"), id)
	for i := 0; i < len(job.Content); i += 2 {
		if job.Content[i].Value == "cache-mode" {
			job.Content = append(job.Content[:i], job.Content[i+2:]...)
			out, err := yaml.Marshal(&document)
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
	}
	t.Fatalf("job %s declares no cache-mode", id)
	return nil
}

// Removing the cap from any selected-source job of the repository is
// detected, even where the job still passes save_caches false.
func TestRemovedCacheTokenRestrictionIsDetected(t *testing.T) {
	for _, job := range selectedSourceJobs {
		name, id, _ := strings.Cut(job, "/")
		if job == "tagged-runtime.yml/runtime" {
			// The consumer's cap keeps capped callers compatible; its
			// checkout follows Plan's, which the callers restrict.
			continue
		}
		t.Run(job, func(t *testing.T) {
			files := repositoryWorkflows(t)
			files[name] = withoutJobCacheMode(t, files[name], id)
			violations, err := cachePolicyViolations(files)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(violations, func(v string) bool { return strings.HasPrefix(v, job+" ") }) {
				t.Fatalf("no violation for %s: %q", job, violations)
			}
		})
	}
}

const testCallee = `
on:
  workflow_call:
    inputs:
      ref: {type: string, default: ''}
      save_caches: {type: boolean, default: true}
jobs:
  plan:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@v7
        with:
          ref: ${{ inputs.ref }}
      - uses: actions/cache/save@v6
        if: inputs.save_caches
        with: {path: x, key: k}
  runtime:
    cache-mode: read
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@v7
        with:
          ref: ${{ needs.plan.outputs.checkout }}
`

func TestCachePolicyCases(t *testing.T) {
	for _, test := range []struct {
		name     string
		workflow string
		callee   string // replaces the called workflow when set
		want     string // a violation prefix; empty means none
	}{{
		name: "dispatch of another ref with saves disabled but no cap",
		workflow: `
on: {workflow_dispatch: {inputs: {ref: {type: string}}}}
jobs:
  selected:
    uses: ./.github/workflows/callee.yml
    with:
      ref: ${{ inputs.ref }}
      save_caches: false
`,
		want: "caller.yml/selected passes ref",
	}, {
		name: "dispatch of another ref capped at read",
		workflow: `
on: {workflow_dispatch: {inputs: {ref: {type: string}}}}
jobs:
  selected:
    cache-mode: read
    uses: ./.github/workflows/callee.yml
    with:
      ref: ${{ inputs.ref }}
      save_caches: false
`,
	}, {
		name: "Periodic sample checking out the selected ref",
		workflow: `
on: [schedule, workflow_dispatch]
jobs:
  sample:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@v7
        with:
          ref: ${{ inputs.ref || github.sha }}
      - uses: actions/cache/restore@v6
        with: {path: x, key: k}
`,
		want: "caller.yml/sample checks out",
	}, {
		name: "Periodic sample capped by the workflow",
		workflow: `
on: workflow_dispatch
cache-mode: read
jobs:
  sample:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@v7
        with:
          ref: ${{ needs.plan.outputs.sha }}
`,
	}, {
		name: "/ci call that relies on the issue_comment default",
		workflow: `
on: {issue_comment: {types: [created]}}
jobs:
  runtime:
    uses: ./.github/workflows/callee.yml
    with:
      ref: ${{ needs.command.outputs.sha }}
      save_caches: false
`,
		want: "caller.yml/runtime passes ref",
	}, {
		name: "/ci call capped at read when the called job asks for write",
		workflow: `
on: {issue_comment: {types: [created]}}
jobs:
  runtime:
    cache-mode: read
    uses: ./.github/workflows/callee.yml
    with:
      ref: ${{ needs.command.outputs.sha }}
      save_caches: false
`,
		callee: strings.Replace(testCallee, "  plan:\n", "  plan:\n    cache-mode: write\n", 1),
		want:   "caller.yml/runtime caps ./.github/workflows/callee.yml at read, but its job plan declares write",
	}, {
		name: "a cap of none is narrower than the consumer's read",
		workflow: `
on: workflow_dispatch
jobs:
  selected:
    cache-mode: none
    uses: ./.github/workflows/callee.yml
    with:
      ref: ${{ inputs.ref }}
`,
		want: "caller.yml/selected caps ./.github/workflows/callee.yml at none, but its job runtime declares read",
	}, {
		name: "trusted producer of the pushed commit",
		workflow: `
on: {push: {branches: [develop]}, schedule: [{cron: '17 5 * * 1'}]}
jobs:
  scenarios:
    uses: ./.github/workflows/callee.yml
  campaign:
    uses: ./.github/workflows/callee.yml
    with:
      ref: ${{ github.sha }}
  vulncheck:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@v7
      - uses: actions/cache/save@v6
        with: {path: x, key: k}
`,
	}, {
		name: "an expression is not a cache mode",
		workflow: `
on: workflow_dispatch
jobs:
  selected:
    cache-mode: ${{ inputs.ref == '' && 'write' || 'read' }}
    uses: ./.github/workflows/callee.yml
    with:
      ref: ${{ inputs.ref }}
`,
		want: "caller.yml/selected: cache-mode",
	}} {
		t.Run(test.name, func(t *testing.T) {
			callee := testCallee
			if test.callee != "" {
				callee = test.callee
			}
			violations, err := cachePolicyViolations(map[string][]byte{
				"caller.yml": []byte(test.workflow), "callee.yml": []byte(callee)})
			if err != nil {
				t.Fatal(err)
			}
			if test.want == "" {
				if len(violations) != 0 {
					t.Fatalf("unexpected violations %q", violations)
				}
				return
			}
			if len(violations) != 1 || !strings.HasPrefix(violations[0], test.want) {
				t.Fatalf("violations %q, want one starting with %q", violations, test.want)
			}
		})
	}
}
