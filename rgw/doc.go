// Package rgw prepares RADOS Gateway fixtures in disposable Ceph clusters:
// gateways, S3 users with tenants, Admin Ops capabilities, quotas, S3 key
// rotation, STS roles with reversible policy overrides, reversible rate limits
// and bucket quotas, bucket statistics, bucket resharding, native TLS with
// certificate replacement, and reads of a gateway's counters and effective
// configuration.
// Accounts are in package rgw/account, placement targets and storage classes
// in package rgw/placement, persistent notification queue observations in
// package rgw/notification, multisite orchestration across clusters in
// package rgw/multisite, and comparisons of observed state with an expectation
// in package rgw/expect; this package imports none of them.
//
// Run starts a cluster with at least one gateway. Start adds a gateway to a
// cluster created by ceph.Run or another service package's Run, and
// WithGateways selects gateways for any of those Run functions.
package rgw
