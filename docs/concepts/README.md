# Concepts

## What belongs to the fixture?

An application might report that it wrote an object. To check that claim
independently, a test can inspect the resulting Ceph state. If the test
uses the same application call to set up its input, a defect in that call
can affect both setup and the result.

Let the fixture prepare the conditions. Give the application connection
details and let it use its own client. Decide which observations would
distinguish success from a plausible wrong result before running the test.
See [API purpose](api-purpose.md#purpose-boundary) for how this division
shapes the library.

## When is the state ready?

Starting a daemon, seeing it in a cluster map and completing data recovery
are different events. Choose the condition the next operation depends on.
An observation records what was visible at one point in time. A watch can
help establish the order of changes, but a gap may hide a transition.
An expectation evaluates the evidence supplied to it. The test decides
whether to wait, retry or fail.

Read about [asynchronous behavior](../guides/ceph-configuration.md#asynchronous-ceph-behaviour)
and [watching state](../guides/contexts-and-cleanup.md#watching-state).

## Who owns cleanup?

An error can mean that a request succeeded but its reply never arrived.
A returned handle gives the test a way to resolve that uncertainty.
A container disappearing also need not release a mount held by another
process. Follow [ownership](../guides/contexts-and-cleanup.md#ownership)
and [kernel client recovery](../guides/ceph-kernelclient.md).

## What does a small cluster represent?

A logical zone can exercise placement and routing on one Docker engine.
It cannot demonstrate survival of a physical host failure. Check
[fixture defaults](../guides/ceph-configuration.md#fixture-defaults-that-differ-from-a-stock-cluster)
and compare them with [Ceph architecture](https://docs.ceph.com/en/latest/architecture/)
when choosing the conditions your test needs.
