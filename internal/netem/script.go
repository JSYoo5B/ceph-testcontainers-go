package netem

import _ "embed"

// Script reports, as one JSON object, what a helper sees. "image" checks
// only the executable contract without changing the network; "preflight"
// checks the contract and netem on the loopback of the helper's own
// namespace, with "rate" also netem's rate, with "reorder", "duplicate" or
// "corrupt" those packet faults with a correlation, and with "peers" the prio
// qdisc and u32 classifier, its filter also with a TCP source port key with
// "sport", and with a destination port and a SYN key with "setup"; "inspect
// ADDRESS MAC" finds the interface with that address and MAC in the namespace
// the helper joined, and "index N" the interface with that index; both read
// its qdiscs and egress filters. tc prints each u32 key as another "match"
// member of one object, so the script collects them into a "matches" list
// before they reach a JSON decoder that would keep only the last.
//
//go:embed script.py
var Script string
