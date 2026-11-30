// Package preflight observes, before a fixture starts, whether the Docker
// engine that the fixture would use meets the fixture's prerequisites, and
// returns a report that is safe to share. It covers the engine and every
// fixture feature whose success depends on the engine: block I/O faults,
// network profiles, zone boundaries, CPU limits, host networking, packet
// capture, IPv6 bridges and the RBD immutable object cache. See its README
// for the observation levels and what a report does not prove.
package preflight
