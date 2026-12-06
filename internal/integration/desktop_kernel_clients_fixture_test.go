//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package integration_test

import "testing"

const testFSID = "0b6a2c1e-8f4d-4a57-9b1e-3c2d1f0e9a87"

func TestJudgeKRBDMappingNeedsOneDeviceOfTheFixtureImage(t *testing.T) {
	good := func() krbdMapResult {
		return krbdMapResult{New: []krbdMapping{{ID: "0", ClusterFSID: testFSID, Pool: "p", Name: "subject", ImageID: "abc", Snapshot: "-", ClientID: "client4235"}}}
	}
	if problem := judgeKRBDMapping(good(), testFSID, "p", "subject", "abc"); problem != "" {
		t.Fatalf("a matching mapping was refused: %s", problem)
	}
	for name, mutate := range map[string]func(*krbdMapResult){
		"map failed":      func(r *krbdMapResult) { r.RC = 1 },
		"no new device":   func(r *krbdMapResult) { r.New = nil },
		"two new devices": func(r *krbdMapResult) { r.New = append(r.New, r.New[0]) },
		"other cluster":   func(r *krbdMapResult) { r.New[0].ClusterFSID = "other" },
		"other pool":      func(r *krbdMapResult) { r.New[0].Pool = "q" },
		"namespace":       func(r *krbdMapResult) { r.New[0].Namespace = "ns" },
		"other image":     func(r *krbdMapResult) { r.New[0].Name = "bystander" },
		"recreated image": func(r *krbdMapResult) { r.New[0].ImageID = "def" },
		"snapshot":        func(r *krbdMapResult) { r.New[0].Snapshot = "snap" },
		"no client ID":    func(r *krbdMapResult) { r.New[0].ClientID = "" },
	} {
		r := good()
		mutate(&r)
		if judgeKRBDMapping(r, testFSID, "p", "subject", "abc") == "" {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestJudgePayloadNeedsTheWrittenBytes(t *testing.T) {
	good := payloadResult{Written: "aa", Read: "aa", DeviceBytes: 64 << 20}
	if problem := judgePayload(good, 64<<20); problem != "" {
		t.Fatalf("a matching read-back was refused: %s", problem)
	}
	for name, r := range map[string]payloadResult{
		"different bytes":   {Written: "aa", Read: "bb", DeviceBytes: 64 << 20},
		"nothing written":   {DeviceBytes: 64 << 20},
		"wrong device size": {Written: "aa", Read: "aa", DeviceBytes: 1 << 20},
		"command failed":    {Written: "aa", Read: "aa", DeviceBytes: 64 << 20, RC: 1},
	} {
		if judgePayload(r, 64<<20) == "" {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestJudgeKRBDReleaseKeepsUnrelatedMappings(t *testing.T) {
	subject := krbdMapping{ID: "1", ClusterFSID: testFSID, Pool: "p", Name: "subject", ImageID: "a"}
	bystander := krbdMapping{ID: "0", ClusterFSID: testFSID, Pool: "p", Name: "bystander", ImageID: "b"}
	foreign := krbdMapping{ID: "2", ClusterFSID: "other", Pool: "p", Name: "subject", ImageID: "a"}
	kept := []krbdMapping{bystander, foreign}
	if problem := judgeKRBDRelease([]krbdMapping{bystander, foreign}, &subject, kept); problem != "" {
		t.Fatalf("a clean release was refused: %s", problem)
	}
	reused := subject
	reused.Name, reused.ImageID = "other", "c"
	if problem := judgeKRBDRelease([]krbdMapping{bystander, reused, foreign}, &subject, kept); problem != "" {
		t.Fatalf("a device ID reused by another image counted as the old mapping: %s", problem)
	}
	for name, after := range map[string][]krbdMapping{
		"still mapped":      {subject, bystander, foreign},
		"bystander removed": {foreign},
		"foreign removed":   {bystander},
	} {
		if judgeKRBDRelease(after, &subject, kept) == "" {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestJudgeKernelMountNeedsTheKernelClientOfTheFixture(t *testing.T) {
	good := func() []kernelMount {
		return []kernelMount{{"/mnt/ctg-subject", "ceph", "172.17.0.2:3300:/", "rw,name=u,fsid=" + testFSID + ",mds_namespace=fs,ms_mode=prefer-crc"}}
	}
	if problem := judgeKernelMount(good(), "/mnt/ctg-subject", "u", "fs", testFSID, "/"); problem != "" {
		t.Fatalf("a matching mount was refused: %s", problem)
	}
	alias := good()
	alias[0][3] = "rw,name=u,fsid=" + testFSID + ",fs=fs"
	if problem := judgeKernelMount(alias, "/mnt/ctg-subject", "u", "fs", testFSID, "/"); problem != "" {
		t.Fatalf("the fs= spelling was refused: %s", problem)
	}
	for name, mutate := range map[string]func([]kernelMount){
		"not mounted":   func(m []kernelMount) { m[0][0] = "/mnt/other" },
		"fuse":          func(m []kernelMount) { m[0][1] = "fuse.ceph-fuse" },
		"other root":    func(m []kernelMount) { m[0][2] = "172.17.0.2:3300:/dir" },
		"other user":    func(m []kernelMount) { m[0][3] = "rw,name=v,fsid=" + testFSID + ",mds_namespace=fs" },
		"other cluster": func(m []kernelMount) { m[0][3] = "rw,name=u,fsid=other,mds_namespace=fs" },
		"other fs":      func(m []kernelMount) { m[0][3] = "rw,name=u,fsid=" + testFSID + ",mds_namespace=fs2" },
	} {
		m := good()
		mutate(m)
		if judgeKernelMount(m, "/mnt/ctg-subject", "u", "fs", testFSID, "/") == "" {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestKernelSessionNeedsOneOpenKernelSession(t *testing.T) {
	session := func(id uint64, user, root, state, kernel, cephVersion string) mdsSession {
		var s mdsSession
		s.ID, s.State = id, state
		s.Metadata.EntityID, s.Metadata.Root, s.Metadata.KernelVersion, s.Metadata.CephVersion = user, root, kernel, cephVersion
		return s
	}
	other := session(9, "u", "/bystander", "open", "7.0.14-linuxkit", "")
	if s, problem := kernelSession([]mdsSession{session(4, "u", "/", "open", "7.0.14-linuxkit", ""), other}, "u", "/", "7.0.14-linuxkit"); problem != "" || s.ID != 4 {
		t.Fatalf("the kernel session was not found: %d %s", s.ID, problem)
	}
	for name, sessions := range map[string][]mdsSession{
		"none":         {other},
		"two":          {session(4, "u", "/", "open", "7.0.14-linuxkit", ""), session(5, "u", "/", "open", "7.0.14-linuxkit", "")},
		"opening":      {session(4, "u", "/", "opening", "7.0.14-linuxkit", "")},
		"userspace":    {session(4, "u", "/", "open", "", "20.2.4")},
		"other kernel": {session(4, "u", "/", "open", "6.8.0", "")},
		"other user":   {session(4, "v", "/", "open", "7.0.14-linuxkit", "")},
	} {
		if _, problem := kernelSession(sessions, "u", "/", "7.0.14-linuxkit"); problem == "" {
			t.Errorf("%s: accepted", name)
		}
	}
}
