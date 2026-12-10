//go:build ceph_bug_79803

package multisite

// remoteSigning is what adminArgv adds to a fixture command on the
// compatibility path of Ceph Tracker 79803: the client signs its requests to
// another zone's gateway with AWS signature version 2.
//
// A gateway of the affected release refuses a version 4 request whose
// x-amz-content-sha256 header is not among its signed headers, and the same
// release's radosgw-admin sends every request without a payload that way, so
// a secondary's realm pull and the period commit it forwards to the metadata
// master are refused. A version 2 signature covers every x-amz- header. The
// option changes only how the fixture's client signs what it sends; how a
// gateway verifies a request, the SUT's included, stays the release's own.
var remoteSigning = []string{"--rgw-s3-client-max-sig-ver", "2"}
