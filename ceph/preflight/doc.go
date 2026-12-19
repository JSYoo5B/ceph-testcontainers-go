// Package preflight observes, before a fixture starts, whether the Docker
// engine that the fixture would use meets the fixture's prerequisites, and
// returns a report that is safe to share. LevelInspect reads engine metadata.
// LevelHelper also runs temporary probes. A successful probe establishes
// only the prerequisites it checked. Fixture startup can still fail.
//
// EstimateResources compares fixture memory and disk needs with a supplied
// budget. ObserveResources samples free capacity on the selected engine.
package preflight
