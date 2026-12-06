// Command mutationmeasure runs a bounded, opt-in mutation measurement of selected
// unit-tested Go source with a pinned Gremlins release, and reports per-site
// engine statuses. It is a measurement for review, not a gate: it defines no
// score threshold, and no CI job or other check runs it.
//
// # Usage
//
//	go run ./internal/tools/mutationmeasure -target DIR -files FILE[,FILE...] [-timeout 10m] [-o REPORT.json]
//
// Flags:
//
//   - -target: module-relative package directory, for example
//     internal/naming. Required; "." and patterns such as ./... are refused.
//     Gremlins runs the tests of the whole subtree DIR/... for coverage and
//     the tests of each mutated file's own package for its mutants.
//   - -files: module-relative non-test Go files under the target to mutate,
//     comma-separated. Required. Every other non-test Go file of the subtree
//     is excluded from mutation.
//   - -timeout: wall-clock limit of the whole measurement (default 10m),
//     including the engine download, the baseline and both engine runs.
//   - -workers, -test-cpu: engine workers and the -cpu of each mutant's test
//     run (default 1 each).
//   - -timeout-min, -timeout-coefficient: the engine's per-mutant timeout is
//     the coverage run's duration times the coefficient (default 10), and at
//     least the minimum (default 5s).
//   - -archive: a local copy of the pinned release archive, verified like a
//     download. Without it the archive is downloaded from the release page.
//   - -o: file for the JSON report. Without it the JSON goes to standard
//     output. The human summary always goes to standard error.
//
// The engine is Gremlins v0.7.0, the release archive of the host's platform,
// verified against the SHA-256 pinned in engine.go. It is not a module
// dependency. Only the conditional-negation operator is enabled.
//
// # What a run does
//
// The tracked and untracked, not ignored, files of the caller's checkout are
// copied to a temporary directory, so uncommitted edits are measured and the
// checkout is never written. A symbolic link is copied as a link only when it
// resolves to a copied file or directory; an absolute link, one that leaves
// the checkout or one that does not resolve (for example to an ignored file)
// makes the run incomplete before any command runs. The report records the revision, whether the
// checkout was dirty, and the dirty paths. In the copy the command runs, in
// order and with GOWORK=off, CGO_ENABLED=0 and GOFLAGS=-mod=readonly:
//
//  1. go test -count=1 ./DIR/... as the uncached baseline;
//  2. a Gremlins dry run, which lists the candidate sites and their coverage;
//  3. the Gremlins run, with one worker by default.
//
// At the deadline or on SIGINT or SIGTERM, the running command and every
// process it started are stopped and killed, and the measurement is
// incomplete. The temporary directory, with the copy, the mutants, the engine
// and its logs, is removed in every case; the report says whether that and
// the termination of the processes succeeded.
//
// # Verdicts
//
// complete: the baseline passed, both engine runs exited zero with a report
// that parses, matches the v0.7.0 format, keeps its counts consistent, names
// only the selected files and the enabled operator, and lists the same sites
// in both runs, the run executed at least one site, and the checkout did not
// change. Only this verdict exits 0.
//
// unmeasured: the selected files have no candidate site, or none that a test
// covers. This is not a pass.
//
// incomplete: anything else, for example a failing baseline, a missing,
// partial or inconsistent report, an engine error line or exit status, the
// deadline or an interruption. Gremlins v0.7.0 can exit zero from a canceled
// run without a report, so the exit status alone never completes a run.
//
// KILLED is the engine's classification: a test run of the mutant's package
// exited with status 1. It is not a verified semantic detection. LIVED is a
// review candidate, not a defect. TIMED OUT, NOT VIABLE, NOT COVERED and
// SKIPPED stay separate. See docs/contributing/testing.md for how to read and
// follow up a report.
package main
