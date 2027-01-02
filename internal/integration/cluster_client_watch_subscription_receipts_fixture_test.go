package integration_test

import (
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
)

// mgrReplacementCase feeds await_mgr_replacement one synthetic observation
// per half second of a synthetic clock and repeats the last one until the
// wait ends.
const mgrReplacementCase = `
import json,sys
case=json.loads(sys.argv[1]); now=[0.0]
def mgrmap(epoch,gid,available,addr):
    return {'epoch':epoch,'active_gid':gid,'active_name':'a' if gid else '','available':available,
            'active_addrs':{'addrvec':[{'type':'v2','addr':addr,'nonce':gid}] if addr else []}}
def observe():
    o=case[min(int(now[0]*2),len(case)-1)]
    return mgrmap(*o['map']),{'mgrmap':[['mon.0',e] for e,_ in o['versions']],'mgr_versions':o['versions'],'mgr_sessions':o['sessions']}
def sleep(seconds): now[0]+=seconds
history,_=await_mgr_replacement(mgr_registration(mgrmap(5,4106,True,'10.0.0.1:6800')),observe,10,lambda:now[0],sleep)
print(json.dumps([[h['epoch'],h['gid'],h['available']] for h in history]))
`

// The registrations are synthetic. They test the decision and its report, not
// a MON or a MgrClient.
func TestManagerReplacementObservation(t *testing.T) {
	const (
		starting    = `{"map":[6,4106,false,""],"versions":[[5,"old"],[6,""]],"sessions":["v2:10.0.0.1:6800/4106"]}`
		reused      = `{"map":[7,4106,true,"10.0.0.1:6800"],"versions":[[7,"v2:10.0.0.1:6800/4106"]],"sessions":["v2:10.0.0.1:6800/4106"]}`
		vacant      = `{"map":[7,0,false,""],"versions":[[7,""]],"sessions":[]}`
		unavailable = `{"map":[8,4200,false,""],"versions":[[8,""]],"sessions":[]}`
		replaced    = `{"map":[9,4200,true,"10.0.0.1:6801"],"versions":[[8,""],[9,"v2:10.0.0.1:6801/4200"]],"sessions":["v2:10.0.0.1:6801/4200"]}`
		undelivered = `{"map":[9,4200,true,"10.0.0.1:6801"],"versions":[[8,""]],"sessions":[]}`
		sessionless = `{"map":[9,4200,true,"10.0.0.1:6801"],"versions":[[9,"v2:10.0.0.1:6801/4200"]],"sessions":["v2:10.0.0.1:6800/4106"]}`
		unchanged   = `{"map":[5,4106,true,"10.0.0.1:6800"],"versions":[[5,"old"]],"sessions":[]}`
	)
	for name, tc := range map[string]struct {
		observations []string
		history      string
		failure      []string
	}{
		"old GID starting, then replaced": {observations: []string{starting, vacant, unavailable, undelivered, replaced},
			history: `[[6, 4106, false], [7, 0, false], [8, 4200, false], [9, 4200, true]]`},
		"promoted at once": {observations: []string{unavailable, replaced}, history: `[[8, 4200, false], [9, 4200, true]]`},
		"old GID reused": {observations: []string{starting, reused},
			failure: []string{"the failed GID is active", "'epoch': 6", "'epoch': 7", "'gid': 4106", "'available': False", "'available': True"}},
		"map not delivered": {observations: []string{starting, undelivered},
			failure: []string{"the client did not take the MgrMap of the replacement", "'epoch': 6", "'gid': 4200", "'mgr_versions': [[8, '']]"}},
		"no client session": {observations: []string{sessionless},
			failure: []string{"the client opened no session with the replacement", "'mgr_sessions': ['v2:10.0.0.1:6800/4106']"}},
		"never available": {observations: []string{unavailable}, failure: []string{"the replacement MGR is not available"}},
		"no active MGR":   {observations: []string{vacant}, failure: []string{"no MGR is active"}},
		"no new map":      {observations: []string{unchanged}, failure: []string{"the MgrMap did not advance"}},
	} {
		t.Run(name, func(t *testing.T) {
			input := "[" + strings.Join(tc.observations, ",") + "]"
			if !json.Valid([]byte(input)) {
				t.Fatalf("invalid observations %s", input)
			}
			out, err := exec.CommandContext(t.Context(), "python3", "-I", "-c", mgrReplacementScript+mgrReplacementCase, input).CombinedOutput()
			text := strings.TrimSpace(string(out))
			if tc.failure == nil {
				if err != nil || text != tc.history {
					t.Fatalf("observation = %v, %s, want %s", err, text, tc.history)
				}
				return
			}
			if err == nil {
				t.Fatalf("accepted without a replacement: %s", text)
			}
			for _, want := range tc.failure {
				if !strings.Contains(text, want) {
					t.Errorf("failure does not report %q: %s", want, text)
				}
			}
		})
	}
}
