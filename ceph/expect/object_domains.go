package expect

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// ObjectReplicas selects which mapped OSD set of an object is checked.
type ObjectReplicas string

// The OSD sets an ObjectDomains can check.
const (
	// ObjectReplicasUp selects the set that CRUSH wants for the object.
	ObjectReplicasUp ObjectReplicas = "up"
	// ObjectReplicasActing selects the set that serves the object now.
	ObjectReplicasActing ObjectReplicas = "acting"
)

// ObjectDomains states how the replicas of one object in a replicated pool
// must spread over the failure domains of the CRUSH hierarchy. It joins one
// ceph.Pool.ObjectPlacement with one ceph.Observer.CRUSHHierarchy, both of
// the same OSDMap epoch.
//
// FSID, when set, pins the cluster. ID of Pool pins the pool and Name, when
// set, its name; no other field of Pool is read. Namespace and Object name
// the object, "" being the default namespace. Replicas chooses the up or the
// acting set, which can differ while the cluster moves data.
//
// Size is the required number of replicas. Placement is the required rule:
// CRUSHRoot and FailureDomain (osd, host, rack or zone) must be set, and an
// empty DeviceClass requires a rule without a class. Each replica must be an
// OSD on that root and class branch, in a failure domain of its own.
//
// A match describes where the object maps, not that it exists, that its
// replicas hold the data or that they would survive an outage. A pool rule
// that ceph.CRUSHPool.Placement cannot interpret, which includes those of
// erasure-coded pools, gives no verdict.
type ObjectDomains struct {
	FSID              string
	Pool              ceph.PoolState
	Namespace, Object string
	Replicas          ObjectReplicas
	Size              int
	Placement         ceph.PoolPlacement
}

// ObjectDomainReason names why an object's mapping does not satisfy an
// ObjectDomains.
type ObjectDomainReason string

// The reasons an ObjectDomainEvaluation reports.
const (
	// ObjectDomainFSID means that the observations belong to another
	// cluster. Nothing else is compared.
	ObjectDomainFSID ObjectDomainReason = "fsid"
	// ObjectDomainPool means that the object belongs to another pool, such as
	// one recreated under the same name. Nothing else is compared.
	ObjectDomainPool ObjectDomainReason = "pool"
	// ObjectDomainObject means that the mapping is of another object or
	// namespace. Nothing else is compared.
	ObjectDomainObject ObjectDomainReason = "object"
	// ObjectDomainRule means that the pool's rule has another root, failure
	// domain or device class. The OSDs are still checked against Placement.
	ObjectDomainRule ObjectDomainReason = "rule"
	// ObjectDomainSize means that the set has another number of replicas.
	// Missing slots do not count.
	ObjectDomainSize ObjectDomainReason = "size"
	// ObjectDomainClass means that an OSD on the root has another device
	// class.
	ObjectDomainClass ObjectDomainReason = "device-class"
	// ObjectDomainOffBranch means that an OSD is not below the root.
	ObjectDomainOffBranch ObjectDomainReason = "off-branch"
	// ObjectDomainNone means that an OSD is below the root but in no bucket
	// of the failure domain type.
	ObjectDomainNone ObjectDomainReason = "no-domain"
	// ObjectDomainShared means that several replicas are in one failure
	// domain.
	ObjectDomainShared ObjectDomainReason = "shared-domain"
)

// ObjectDomainMismatch is one failed condition. Target is the OSD ("osd.3")
// or the bucket with its native ID ("host rack1-a (-5)"), empty where the
// condition concerns the whole mapping. Want and Observed are the compared
// values as text; ObjectDomainShared lists the OSDs in Observed.
type ObjectDomainMismatch struct {
	Reason         ObjectDomainReason
	Target         string
	Want, Observed string
}

// String names the target, the reason and the compared values.
func (m ObjectDomainMismatch) String() string {
	target := string(m.Reason)
	if m.Target != "" {
		target = m.Target + " " + target
	}
	return fmt.Sprintf("%s: want %s, observed %s", target, m.Want, m.Observed)
}

// ObjectDomainEvaluation is the result of evaluating one object mapping.
// Expectation, Object and Hierarchy are deep copies of what was evaluated.
// Mismatches follow the order of the reason constants, those of single OSDs
// by OSD ID and shared domains by their lowest OSD ID. Matched means there
// are none.
type ObjectDomainEvaluation struct {
	Expectation ObjectDomains
	Object      ceph.ObjectPlacement
	Hierarchy   ceph.CRUSHHierarchy
	Mismatches  []ObjectDomainMismatch
	Matched     bool
}

// String summarizes the expectation and at most eight mismatches.
func (e ObjectDomainEvaluation) String() string {
	var b strings.Builder
	x := e.Expectation
	fmt.Fprintf(&b, "object %s in pool %s want %d %s replicas on %s at osdmap %d: ",
		objectText(x.Namespace, x.Object), poolText(x.Pool), x.Size, x.Replicas, placementText(x.Placement), e.Object.OSDMapEpoch)
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate joins one object mapping with one CRUSH hierarchy and checks the
// replicas. It reads only its arguments: no query, wait or retry, and no
// CRUSH calculation. A mismatch is a result; an error means no verdict.
//
// An invalid FSID, a pool ID below 1, an empty object, root or failure
// domain, an unknown failure domain or replica set and a size below 1 are
// ceph.ErrInvalidRequest. Observations of the expected object whose OSDMap
// epochs differ return an error that matches ceph.ErrSampleChanged: read
// both again. Incomplete or inconsistent observations, observations of two
// clusters, a pool or OSD that the hierarchy lacks, a rule that has no
// interpretation and an OSD below several failure domains of the type give
// another error. The result shares no slice with its arguments.
//
//purpose:observation
func (e ObjectDomains) Evaluate(object ceph.ObjectPlacement, hierarchy ceph.CRUSHHierarchy) (ObjectDomainEvaluation, error) {
	if err := e.validate(); err != nil {
		return ObjectDomainEvaluation{}, err
	}
	replicas, err := e.replicas(object)
	if err != nil {
		return ObjectDomainEvaluation{}, fmt.Errorf("malformed object placement: %w", err)
	}
	tree, err := newCRUSHTree(hierarchy)
	if err != nil {
		return ObjectDomainEvaluation{}, fmt.Errorf("malformed CRUSH hierarchy: %w", err)
	}
	if other, err := fsidDiffers(object.FSID, hierarchy.FSID); err != nil || other {
		return ObjectDomainEvaluation{}, errors.New("the object placement and the CRUSH hierarchy belong to different clusters")
	}

	r := ObjectDomainEvaluation{Expectation: e, Object: object, Hierarchy: cloneHierarchy(hierarchy)}
	r.Object.Up, r.Object.Acting = slices.Clone(object.Up), slices.Clone(object.Acting)
	if other, _ := fsidDiffers(e.FSID, object.FSID); other {
		r.add(ObjectDomainFSID, "", e.FSID, object.FSID)
		return r, nil
	}
	if object.PoolID != e.Pool.ID || e.Pool.Name != "" && object.PoolName != e.Pool.Name {
		r.add(ObjectDomainPool, "", poolText(e.Pool), poolText(ceph.PoolState{Name: object.PoolName, ID: object.PoolID}))
		return r, nil
	}
	if object.Namespace != e.Namespace || object.Object != e.Object {
		r.add(ObjectDomainObject, "", objectText(e.Namespace, e.Object), objectText(object.Namespace, object.Object))
		return r, nil
	}
	if object.OSDMapEpoch != hierarchy.Epoch {
		return ObjectDomainEvaluation{}, fmt.Errorf("object placement at OSDMap epoch %d and CRUSH hierarchy at %d: %w", object.OSDMapEpoch, hierarchy.Epoch, ceph.ErrSampleChanged)
	}
	index := slices.IndexFunc(hierarchy.Pools, func(p ceph.CRUSHPool) bool { return p.ID == object.PoolID })
	if index < 0 || hierarchy.Pools[index].Name != object.PoolName {
		return ObjectDomainEvaluation{}, fmt.Errorf("the CRUSH hierarchy does not list pool %s/%d", object.PoolName, object.PoolID)
	}
	rule := hierarchy.Pools[index].Placement
	if rule == nil {
		return ObjectDomainEvaluation{}, fmt.Errorf("rule %d of pool %s has no simple replicated interpretation", hierarchy.Pools[index].RuleID, object.PoolName)
	}
	if *rule != e.Placement {
		r.add(ObjectDomainRule, "", placementText(e.Placement), placementText(*rule))
	}
	if len(replicas) != e.Size {
		r.add(ObjectDomainSize, "", strconv.Itoa(e.Size), fmt.Sprintf("%d in %s", len(replicas), osdsText(e.vector(object))))
	}
	if err := r.checkDomains(tree, replicas); err != nil {
		return ObjectDomainEvaluation{}, err
	}
	r.Matched = len(r.Mismatches) == 0
	return r, nil
}

func (r *ObjectDomainEvaluation) add(reason ObjectDomainReason, target, want, observed string) {
	r.Mismatches = append(r.Mismatches, ObjectDomainMismatch{Reason: reason, Target: target, Want: want, Observed: observed})
}

// checkDomains attributes each replica, sorted by OSD ID, to one bucket on
// the selected branch.
func (r *ObjectDomainEvaluation) checkDomains(tree crushTree, replicas []int) error {
	want := r.Expectation.Placement
	branch, err := tree.branch(want.CRUSHRoot, want.DeviceClass, want.FailureDomain)
	if err != nil {
		return err
	}
	// The branch without a class tells an OSD of another class on the root
	// from one that is elsewhere.
	root := branch
	if want.DeviceClass != "" {
		if root, err = tree.branch(want.CRUSHRoot, "", want.FailureDomain); err != nil {
			return err
		}
	}
	var class, offBranch, noDomain []ObjectDomainMismatch
	members := make(map[int][]int)
	var domains []int
	for _, osd := range replicas {
		device, ok := tree.devices[osd]
		if !ok {
			return fmt.Errorf("the CRUSH hierarchy does not list osd.%d of the object placement", osd)
		}
		target := "osd." + strconv.Itoa(osd)
		found, onBranch := branch[osd]
		_, onRoot := root[osd]
		switch {
		case !onBranch && onRoot && device.Class != want.DeviceClass:
			class = append(class, ObjectDomainMismatch{ObjectDomainClass, target, want.DeviceClass, expectfmt.QuoteEmpty(device.Class)})
			continue
		case !onBranch && !onRoot:
			offBranch = append(offBranch, ObjectDomainMismatch{ObjectDomainOffBranch, target, "below root " + want.CRUSHRoot, "elsewhere"})
			continue
		case !onBranch || want.DeviceClass != "" && device.Class != want.DeviceClass:
			return fmt.Errorf("the CRUSH hierarchy contradicts the device class of osd.%d", osd)
		case len(found) > 1:
			return fmt.Errorf("osd.%d is below several %s buckets %v, so its failure domain is ambiguous", osd, want.FailureDomain, slices.Sorted(maps.Keys(found)))
		case len(found) == 0:
			noDomain = append(noDomain, ObjectDomainMismatch{ObjectDomainNone, target, "in a " + want.FailureDomain, "none"})
			continue
		}
		for domain := range found {
			if members[domain] == nil {
				domains = append(domains, domain)
			}
			members[domain] = append(members[domain], osd)
		}
	}
	r.Mismatches = slices.Concat(r.Mismatches, class, offBranch, noDomain)
	for _, domain := range domains {
		if osds := members[domain]; len(osds) > 1 {
			r.add(ObjectDomainShared, fmt.Sprintf("%s %s (%d)", want.FailureDomain, tree.buckets[domain].Name, domain), "one replica", "osds "+osdsText(osds))
		}
	}
	return nil
}

func (e ObjectDomains) validate() error {
	problem := ""
	switch {
	case e.Pool.ID < 1:
		problem = "pins no positive pool ID"
	case e.Object == "":
		problem = "names no object"
	case e.Replicas != ObjectReplicasUp && e.Replicas != ObjectReplicasActing:
		problem = fmt.Sprintf("selects unknown replicas %q", e.Replicas)
	case e.Size < 1:
		problem = "wants no positive size"
	case e.Placement.CRUSHRoot == "":
		problem = "names no CRUSH root"
	case !slices.Contains([]string{"osd", "host", "rack", "zone"}, e.Placement.FailureDomain):
		problem = fmt.Sprintf("wants unknown failure domain %q", e.Placement.FailureDomain)
	}
	if _, ok := nativeUUID(e.FSID); e.FSID != "" && !ok {
		problem = "pins an invalid FSID"
	}
	if problem != "" {
		return fmt.Errorf("%w: object domain expectation %s", ceph.ErrInvalidRequest, problem)
	}
	return nil
}

func (e ObjectDomains) vector(object ceph.ObjectPlacement) []int {
	if e.Replicas == ObjectReplicasUp {
		return object.Up
	}
	return object.Acting
}

// missingOSD is CRUSH_ITEM_NONE, an empty slot of an OSD set.
const missingOSD = 2147483647

// replicas checks the mapping and returns the OSDs of the selected set,
// without missing slots, in ascending order.
func (e ObjectDomains) replicas(object ceph.ObjectPlacement) ([]int, error) {
	if _, ok := nativeUUID(object.FSID); !ok {
		return nil, errors.New("no valid FSID")
	}
	if object.PoolID < 0 || object.PoolName == "" || object.Object == "" || object.OSDMapEpoch == 0 {
		return nil, errors.New("no pool, object or OSDMap epoch")
	}
	if id, err := ceph.ParsePGID(string(object.PGID)); err != nil || !strings.HasPrefix(string(id), strconv.FormatInt(object.PoolID, 10)+".") {
		return nil, fmt.Errorf("pg %q is not a PG of pool %d", object.PGID, object.PoolID)
	}
	vector := e.vector(object)
	if vector == nil {
		return nil, fmt.Errorf("no %s set", e.Replicas)
	}
	osds := slices.DeleteFunc(slices.Clone(vector), func(osd int) bool { return osd == missingOSD })
	slices.Sort(osds)
	if len(osds) > 0 && osds[0] < 0 || len(slices.Compact(slices.Clone(osds))) != len(osds) {
		return nil, fmt.Errorf("invalid or repeated OSD in %s", osdsText(vector))
	}
	return osds, nil
}

// crushTree indexes a hierarchy by native ID.
type crushTree struct {
	buckets map[int]ceph.CRUSHBucket
	devices map[int]ceph.CRUSHDevice
}

func newCRUSHTree(h ceph.CRUSHHierarchy) (crushTree, error) {
	tree := crushTree{buckets: make(map[int]ceph.CRUSHBucket, len(h.Buckets)), devices: make(map[int]ceph.CRUSHDevice, len(h.Devices))}
	if _, ok := nativeUUID(h.FSID); !ok || h.Epoch == 0 {
		return tree, errors.New("no valid FSID or OSDMap epoch")
	}
	for _, d := range h.Devices {
		if _, dup := tree.devices[d.ID]; dup || d.ID < 0 {
			return tree, fmt.Errorf("device %d is invalid or repeated", d.ID)
		}
		tree.devices[d.ID] = d
	}
	for _, b := range h.Buckets {
		if _, dup := tree.buckets[b.ID]; dup || b.ID >= 0 || b.Name == "" || b.Type == "" {
			return tree, fmt.Errorf("bucket %d is invalid or repeated", b.ID)
		}
		tree.buckets[b.ID] = b
	}
	for _, b := range h.Buckets {
		for _, child := range b.Children {
			_, bucket := tree.buckets[child.ID]
			_, device := tree.devices[child.ID]
			if !bucket && !device {
				return tree, fmt.Errorf("bucket %d has unknown child %d", b.ID, child.ID)
			}
		}
	}
	if tree.cyclic() {
		return tree, errors.New("the buckets form a cycle")
	}
	pools := make(map[int64]bool, len(h.Pools))
	for _, p := range h.Pools {
		if pools[p.ID] {
			return tree, fmt.Errorf("pool %d is repeated", p.ID)
		}
		pools[p.ID] = true
		// An interpreted rule takes a root of this hierarchy. Another root
		// that only the caller names may be absent.
		if p.Placement != nil && len(tree.roots(p.Placement.CRUSHRoot, p.Placement.DeviceClass)) == 0 {
			return tree, fmt.Errorf("the root of rule %d of pool %d is missing", p.RuleID, p.ID)
		}
	}
	return tree, nil
}

// cyclic reports whether a bucket is its own descendant. A bucket with
// several parents is no cycle.
func (t crushTree) cyclic() bool {
	open, done := make(map[int]bool), make(map[int]bool)
	var visit func(int) bool
	visit = func(id int) bool {
		if open[id] {
			return true
		}
		if done[id] {
			return false
		}
		open[id] = true
		for _, child := range t.buckets[id].Children {
			if visit(child.ID) {
				return true
			}
		}
		delete(open, id)
		done[id] = true
		return false
	}
	for id := range t.buckets {
		if visit(id) {
			return true
		}
	}
	return false
}

// roots returns the IDs of the root buckets of one class. Ceph keeps a shadow
// copy of each root for each class, named root~class.
func (t crushTree) roots(root, class string) []int {
	name := root
	if class != "" {
		name += "~" + class
	}
	var ids []int
	for id, b := range t.buckets {
		if b.Type == "root" && b.Name == name && b.Class == class {
			ids = append(ids, id)
		}
	}
	return ids
}

// branch maps each OSD below the root of a class to the IDs of its ancestors
// of the failure domain type; for the type osd that is the OSD itself. A
// class has its own shadow branch, so one branch never counts a bucket and
// its shadow. An absent root has no OSDs.
func (t crushTree) branch(root, class, domain string) (map[int]map[int]bool, error) {
	start := t.roots(root, class)
	if len(start) > 1 {
		return nil, fmt.Errorf("the CRUSH hierarchy has %d roots named %s of class %q", len(start), root, class)
	}
	osds := make(map[int]map[int]bool)
	// A bucket can have several parents. Visit it once for each distinct
	// ancestor.
	type step struct{ id, ancestor int }
	seen := make(map[step]bool)
	var visit func(step)
	visit = func(s step) {
		if seen[s] {
			return
		}
		seen[s] = true
		if s.id >= 0 {
			if osds[s.id] == nil {
				osds[s.id] = make(map[int]bool)
			}
			if domain == "osd" {
				osds[s.id][s.id] = true
			} else if s.ancestor != 0 {
				osds[s.id][s.ancestor] = true
			}
			return
		}
		bucket := t.buckets[s.id]
		for _, child := range bucket.Children {
			if bucket.Type == domain {
				visit(step{child.ID, bucket.ID})
			}
			if bucket.Type != domain || s.ancestor != 0 {
				visit(step{child.ID, s.ancestor})
			}
		}
	}
	for _, id := range start {
		visit(step{id: id})
	}
	return osds, nil
}

func cloneHierarchy(h ceph.CRUSHHierarchy) ceph.CRUSHHierarchy {
	h.Buckets, h.Devices, h.Pools = slices.Clone(h.Buckets), slices.Clone(h.Devices), slices.Clone(h.Pools)
	for i := range h.Buckets {
		h.Buckets[i].Children = slices.Clone(h.Buckets[i].Children)
	}
	for i := range h.Pools {
		h.Pools[i].Placement = clonePointer(h.Pools[i].Placement)
	}
	return h
}

// objectText keeps the namespace and the object name apart, since either can
// contain a slash.
func objectText(namespace, object string) string {
	return fmt.Sprintf("%q in namespace %q", object, namespace)
}

func placementText(p ceph.PoolPlacement) string {
	text := "root=" + p.CRUSHRoot + " domain=" + p.FailureDomain
	if p.DeviceClass != "" {
		text += " class=" + p.DeviceClass
	}
	return text
}
