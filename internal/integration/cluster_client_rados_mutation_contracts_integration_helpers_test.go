package integration_test

import (
	_ "embed"

	"fmt"
)

// contractObject is an object as the reading client saw it. Nil Exists means
// the readback did not say whether the object exists.
type contractObject struct {
	Exists  *bool   `json:"exists"`
	Size    int     `json:"size"`
	Data    string  `json:"data"`
	XAttr   *string `json:"xattr"`
	Version uint64  `json:"version"`
}

func (o contractObject) exists() bool { return o.Exists != nil && *o.Exists }

// radosWriteOpScript defines librados_write and librados_zero, which run a
// write operation through librados itself on a client connection of their
// own and return its result: 0 or a negative errno.
//
// The probes zero through librados_zero rather than python-rados: its
// WriteOp.zero(offset, length) passes length and offset to
// rados_write_op_zero in reverse on Squid 19.2.0 to 19.2.3, so a range whose
// offset and length differ would be zeroed at the wrong place there.
const radosWriteOpScript = `import ctypes
def librados_write(pool,namespace,name,build):
    lib=ctypes.CDLL('librados.so.2')
    lib.rados_create_write_op.restype=ctypes.c_void_p
    cluster=ctypes.c_void_p(); io=ctypes.c_void_p(); op=None
    assert lib.rados_create2(ctypes.byref(cluster),b'ceph',b'client.admin',ctypes.c_uint64(0))==0
    try:
        assert lib.rados_conf_read_file(cluster,b'/etc/ceph/ceph.conf')==0
        assert lib.rados_connect(cluster)==0
        assert lib.rados_ioctx_create(cluster,pool.encode(),ctypes.byref(io))==0
        lib.rados_ioctx_set_namespace(io,namespace.encode())
        op=ctypes.c_void_p(lib.rados_create_write_op())
        build(lib,op)
        return lib.rados_write_op_operate(op,io,name.encode(),None,0)
    finally:
        if op is not None:
            lib.rados_release_write_op(op)
        if io.value:
            lib.rados_ioctx_destroy(io)
        lib.rados_shutdown(cluster)
def librados_zero(pool,namespace,name,offset,length):
    return librados_write(pool,namespace,name,lambda lib,op: lib.rados_write_op_zero(op,ctypes.c_uint64(offset),ctypes.c_uint64(length)))
`

func requireContractAbsence(read map[string]contractObject, name string) error {
	object, listed := read[name]
	if !listed || object.Exists == nil {
		return fmt.Errorf("%s readback did not observe presence or absence", name)
	}
	if object.exists() {
		return fmt.Errorf("%s is still present: %+v", name, object)
	}
	return nil
}

// radosMutationContractScript runs one phase of the mutation contracts
// against pool and namespace and prints a JSON receipt. Every result is read
// back by a second client.
//   - contracts: zero, exclusive and idempotent create, and the refusals of
//     cmpext, omap_cmp and cmpxattr guards in compound operations.
//   - prepare: the objects for the late phase.
//   - late: a truncate, a remove and a guarded compound write whose client
//     gives up after timeout seconds while the OSD still holds them.
//   - state: the objects of the late phase.
var radosMutationContractScript = radosMutationDiagnosticsScript + radosWriteOpScript + radosMutationContractScriptBody

//go:embed scripts/rados_mutation_contract.py
var radosMutationContractScriptBody string
