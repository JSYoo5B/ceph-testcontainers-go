# capture/expect

Use `expect.Segment` to check the report returned by `capture.Session.Stop`, including the report that accompanies an error.
Handle the Stop error separately.

```go
// report is the capture.Report from Stop.
var headers, full expect.Evaluation
headers, err = (expect.Segment{MinPackets: 1}).Evaluate(report)
if err != nil {
	t.Fatal(err)
}
full, err = (expect.Segment{MinPackets: 1, FullPackets: true}).Evaluate(report)
if err != nil {
	t.Fatal(err)
}
t.Log(headers, full)
```

A valid, fully delivered file with one snaplen-truncated packet passes the first check and fails the second with `expect.Truncated`.
A header-only test can accept that sample if its own decoder finds the header it needs.
Both checks reject an empty sample.
An evaluation error leaves no verdict.
On a mismatch, inspect `Mismatches` for the field and reason, including unavailable evidence.

[Packet capture](../../docs/guides/capture.md#checking-one-segment) · [API reference](https://pkg.go.dev/github.com/JSYoo5B/ceph-testcontainers-go/capture/expect)

## Related packages

[`capture`](../README.md)
