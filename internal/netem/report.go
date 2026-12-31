package netem

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
)

// Qdisc is one entry of tc's qdisc dump.
type Qdisc struct {
	Kind    string `json:"kind"`
	Handle  string `json:"handle"`
	Parent  string `json:"parent"`
	Root    bool   `json:"root"`
	Options struct {
		Bands   json.RawMessage `json:"bands"`
		Priomap json.RawMessage `json:"priomap"`
		Delay   struct {
			Delay  float64 `json:"delay"`
			Jitter float64 `json:"jitter"`
		} `json:"delay"`
		// Loss is a fraction; tc prints no delay member for a zero delay.
		Loss struct {
			Loss float64 `json:"loss"`
		} `json:"loss-random"`
		// Rate is netem's rate; tc prints no rate member without one.
		Rate  RateMember `json:"rate"`
		Limit int        `json:"limit"`
		// Reorder, Duplicate and Corrupt are netem's packet faults, and Gap
		// its reorder gap; tc prints no fault member without the fault.
		Reorder   FaultMember  `json:"reorder"`
		Duplicate FaultMember  `json:"duplicate"`
		Corrupt   FaultMember  `json:"corrupt"`
		Gap       NumberMember `json:"gap"`
	} `json:"options"`
	Counters
}

// Counters are the statistics that tc prints as members of a qdisc.
type Counters struct {
	Bytes      Counter `json:"bytes"`
	Packets    Counter `json:"packets"`
	Drops      Counter `json:"drops"`
	Overlimits Counter `json:"overlimits"`
	Requeues   Counter `json:"requeues"`
	Backlog    Counter `json:"backlog"`
	Qlen       Counter `json:"qlen"`
}

// Check returns an error for each present, non-null counter that is not a
// whole number in the kernel's 64-bit range.
func (c Counters) Check() error {
	return errors.Join(c.Bytes.present.check("bytes"), c.Packets.present.check("packets"), c.Drops.present.check("drops"),
		c.Overlimits.present.check("overlimits"), c.Requeues.present.check("requeues"), c.Backlog.present.check("backlog"), c.Qlen.present.check("qlen"))
}

// Counter is one statistic of a qdisc. Available tells an observed zero from
// an omitted, null or malformed member, whose Value is zero too. Decoding
// never fails: a statistic does not decide who owns the qdisc.
type Counter struct {
	Value     uint64
	Available bool
	present   member
}

func (c *Counter) UnmarshalJSON(data []byte) error {
	*c = Counter{}
	var value *uint64
	err := json.Unmarshal(data, &value)
	if err == nil && value == nil {
		return nil
	}
	c.present = present(data)
	if err == nil {
		c.Value, c.Available, c.present.valid = *value, true, true
	}
	return nil
}

// RateMember is netem's rate member, an object whose rate is in bytes per
// second. Other qdiscs, such as a foreign tbf, print a plain number under
// the same key; it is not netem's rate, and reads as zero. Check tells a
// present member that is not netem's from an absent one.
type RateMember struct {
	Rate    uint64
	present member
}

func (r *RateMember) UnmarshalJSON(data []byte) error {
	*r = RateMember{present: present(data)}
	var object struct {
		Rate *uint64 `json:"rate"`
	}
	if isObject(data) && json.Unmarshal(data, &object) == nil && object.Rate != nil {
		r.Rate, r.present.valid = *object.Rate, true
	}
	return nil
}

// Check returns an error for a present member that is not netem's rate
// object with a whole rate, under the key name.
func (r RateMember) Check(name string) error { return r.present.check(name) }

// FaultMember is one of netem's reorder, duplicate and corrupt members: an
// object with the probability under the member's own name and its
// correlation, both fractions. Another qdisc's member of the same name that
// is not such an object is not netem's, and reads as no fault. Check tells a
// present member that is not netem's from an absent one.
type FaultMember struct {
	numbers map[string]float64
	// other are the object's keys whose values are not numbers.
	other   map[string]bool
	present member
}

func (f *FaultMember) UnmarshalJSON(data []byte) error {
	*f = FaultMember{present: present(data)}
	var members map[string]json.RawMessage
	if !isObject(data) || json.Unmarshal(data, &members) != nil {
		return nil
	}
	f.present.valid = true
	f.numbers, f.other = map[string]float64{}, map[string]bool{}
	for key, raw := range members {
		if value, ok := number(raw); ok {
			f.numbers[key] = value
		} else {
			f.other[key] = true
		}
	}
	return nil
}

// Fault is the member in percentages; name is its probability's key.
func (f FaultMember) Fault(name string) Fault {
	return Fault{Percent: Percent(f.numbers[name]), Correlation: Percent(f.numbers["correlation"])}
}

// Check returns an error for a present member that is not netem's fault
// object: one without a numeric probability under name, or with a
// correlation that is not a number.
func (f FaultMember) Check(name string) error {
	if err := f.present.check(name); err != nil || f.present.raw == nil {
		return err
	}
	if _, ok := f.numbers[name]; !ok || f.other["correlation"] {
		return f.present.malformed(name)
	}
	return nil
}

// NumberMember is netem's gap, a whole number; another qdisc's member of the
// same name that is not one reads as zero. Check tells a present member that
// is not a whole number from an absent one.
type NumberMember struct {
	Value   int
	present member
}

func (n *NumberMember) UnmarshalJSON(data []byte) error {
	*n = NumberMember{present: present(data)}
	if value, ok := number(data); ok && value == math.Trunc(value) && value >= 0 && value <= math.MaxUint32 {
		n.Value, n.present.valid = int(value), true
	}
	return nil
}

// Check returns an error for a present member that is not a whole number in
// the kernel's 32-bit range, under the key name.
func (n NumberMember) Check(name string) error { return n.present.check(name) }

// member is what a tolerant member decoder keeps of a present member: its
// text, for the error, and whether it had the form that netem prints.
type member struct {
	raw   []byte
	valid bool
}

func present(data []byte) member { return member{raw: bytes.Clone(data)} }

func (m member) check(name string) error {
	if m.raw == nil || m.valid {
		return nil
	}
	return m.malformed(name)
}

// malformed names the member and quotes at most 64 bytes of it.
func (m member) malformed(name string) error {
	text := strings.TrimSpace(string(m.raw))
	if len(text) > 64 {
		text = text[:64] + "..."
	}
	return fmt.Errorf("netem member %s is malformed: %s", name, text)
}

// number reads a JSON number. JSON null decodes into a float64 without an
// error and leaves it zero, so it is refused here rather than read as zero.
func number(data []byte) (float64, bool) {
	var value *float64
	if json.Unmarshal(data, &value) != nil || value == nil {
		return 0, false
	}
	return *value, true
}

func isObject(data []byte) bool { return strings.HasPrefix(strings.TrimSpace(string(data)), "{") }

// CheckNetem checks the members that only netem prints, for a qdisc that
// is the shape's own netem: a present rate, packet fault or gap that does
// not have netem's form cannot be read as an absent or zero setting.
// Another qdisc's members of the same names are not checked.
func (q Qdisc) CheckNetem() error {
	o := q.Options
	return errors.Join(o.Rate.Check("rate"), o.Reorder.Check("reorder"), o.Duplicate.Check("duplicate"), o.Corrupt.Check("corrupt"), o.Gap.Check("gap"))
}

// Report is the JSON object that Script prints.
type Report struct {
	Namespace string   `json:"namespace"`
	NetAdmin  bool     `json:"net_admin"`
	Missing   []string `json:"missing"`
	Broken    []string `json:"broken"`
	Add       []any    `json:"add"`
	Shown     string   `json:"shown"`
	Delete    []any    `json:"delete"`
	// Prio, U32, U32Shown and PrioDelete are the preflight of a profile with
	// peers: a prio root and a u32 filter on the helper's loopback.
	Prio       []any  `json:"prio"`
	U32        []any  `json:"u32"`
	U32Shown   string `json:"u32_shown"`
	PrioDelete []any  `json:"prio_delete"`
	// Rate, RateShown and RateDelete are the preflight of a Rate: a netem
	// qdisc with a rate and a queue limit on the helper's loopback.
	Rate       []any  `json:"rate"`
	RateShown  string `json:"rate_shown"`
	RateDelete []any  `json:"rate_delete"`
	// Faults, FaultsShown and FaultsDelete are the preflight of a Reorder,
	// Duplicate or Corrupt: a netem qdisc with the requested faults, each
	// with a correlation, on the helper's loopback.
	Faults       []any           `json:"faults"`
	FaultsShown  string          `json:"faults_shown"`
	FaultsDelete []any           `json:"faults_delete"`
	Error        string          `json:"error"`
	Qdiscs       json.RawMessage `json:"qdiscs"`
	Filters      json.RawMessage `json:"filters"`
	Links        []struct {
		Name  string `json:"name"`
		Index int    `json:"index"`
	} `json:"interfaces"`
}

// Root returns the root qdisc of the inspected interface.
func (r Report) Root() (Qdisc, error) {
	var qdiscs []Qdisc
	if err := json.Unmarshal(r.Qdiscs, &qdiscs); err != nil {
		return Qdisc{}, fmt.Errorf("parse tc qdisc output: %w", err)
	}
	for _, qdisc := range qdiscs {
		if qdisc.Root {
			return qdisc, nil
		}
	}
	return Qdisc{}, errors.New("tc reported no root qdisc")
}
