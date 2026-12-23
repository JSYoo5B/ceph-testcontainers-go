//go:build all || integration

package integration_test

const scrubRADOSProbe = `import rados,sys,json,hashlib
pool,phase=sys.argv[1:]
client=rados.Rados(conffile='/etc/ceph/ceph.conf',conf={'keyring':'/etc/ceph/ceph.client.admin.keyring','rados_osd_op_timeout':'30','rados_mon_op_timeout':'30'})
client.connect(); io=client.open_ioctx(pool)
def payload(name): return hashlib.sha256(name.encode()).digest()*512
names=['victim','primary-victim','healthy']
try:
    if phase=='seed':
        for name in names: io.write_full(name,payload(name))
    for name in names: assert io.read(name,len(payload(name))+1,0)==payload(name),name
    print(json.dumps({'phase':phase,'verified':len(names)}))
finally:
    io.close(); client.shutdown()
`
