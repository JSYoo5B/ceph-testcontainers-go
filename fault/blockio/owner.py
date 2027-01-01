import json, os, re, stat, subprocess, sys
# work is the directory of the manifests and the backing file. given is the
# keeper instance, or empty to read it from the kernel.
action, name, size, expected, work, given = sys.argv[1:7]
size = int(size)
attempt=sys.argv[7] if action in ("start-detach","detach","detached","detach-started") and len(sys.argv)>7 else ""
if action in ("start-detach","detach","detached","detach-started") and not re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}",attempt):
    raise SystemExit("detach invocation identity is missing or invalid")
detach_path=work+"/detach-"+attempt+".json"
def instance():
    with open("/proc/sys/kernel/random/boot_id") as f: boot=f.read().strip()
    with open("/proc/1/stat") as f: ticks=f.read().rsplit(") ",1)[1].split()[19]
    return boot+":"+ticks+":"+str(os.stat("/proc/self/ns/pid").st_ino)
generation=given or instance()
def emit(value):
    print(json.dumps(dict(value,lease=name,instance=generation,attempt=attempt)),flush=True)
def command(*args):
    p=subprocess.run(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True)
    if p.returncode: raise RuntimeError("%s exited %d: %s"%(args[0],p.returncode,p.stderr[-400:]))
    return p.stdout.strip()
def save(path,value):
    tmp=path+".tmp"
    with open(tmp,"w") as f: json.dump(value,f);f.flush();os.fsync(f.fileno())
    os.replace(tmp,path)
def read(path):
    try:
        with open(path) as f: return json.load(f)
    except FileNotFoundError: return {"done":False}
def load():
    value=read(work+"/create.json")
    if value.get("lease",name)!=name or value.get("instance",generation)!=generation:
        raise RuntimeError("owner manifest identity changed")
    return value
def check_file(value):
    s=os.stat(value["file"],follow_symlinks=False)
    if not stat.S_ISREG(s.st_mode) or s.st_dev!=value["FileDev"] or s.st_ino!=value["Inode"]:
        raise RuntimeError("backing file identity changed")
def associated(path):
    return [line.strip() for line in command("losetup","--list","--associated",path,"--noheadings","--output","NAME").splitlines() if line.strip()]
def spawn(which, attempt=""):
    # Exclusive claim before launching: duplicate calls cannot replay creation
    # or detachment, including a delayed arrival after a cancelled caller.
    mark=work+"/"+which+("-"+attempt if attempt else "")+".started"
    fd=os.open(mark,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
    argv=[sys.executable,"-I",__file__,which,name,str(size),generation,work,given]
    if attempt: argv.append(attempt)
    try:
        subprocess.Popen(argv,start_new_session=True,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    except Exception as error:
        if which=="detach":
            save(detach_path,{"done":True,"Error":str(error),"attempt":attempt})
        elif isinstance(error, OSError):
            # Popen failed to launch the build. No operation on backing
            # resources started, but duplicate dispatch remains fenced.
            save(work+"/create.json",{"lease":name,"instance":generation,"done":True,"Error":str(error),"build_not_launched":True})
        else:
            raise
if expected and expected!=generation:
    raise SystemExit("keeper generation changed; refusing action")
if action=="exec":
    os.environ["TC_DM_UUID"]="TC-BLK-"+name
    os.execvp(sys.argv[7],sys.argv[7:])
elif action=="probe":
    tools=probe_tools(command)[0]
    if tools["state"]!=_OBSERVED: emit({"ErrorKind":tools["kind"],"Error":tools["error"]});sys.exit(0)
    roots=[]
    with open("/proc/self/mountinfo") as f:
        for line in f:
            left,_,right=line.partition(" - ")
            if left.split()[4]==work: roots.append(right.split()[0])
    if roots!=["tmpfs"]: emit({"ErrorKind":_ENVIRONMENT,"Error":"private tmpfs mount was not retained"});sys.exit(0)
    cap=os.statvfs(work);total=cap.f_blocks*cap.f_frsize
    if not size+(64<<20)<=total<size+(64<<20)+4096:
        emit({"ErrorKind":_ENVIRONMENT,"Error":"private tmpfs size differs from the requested bound"});sys.exit(0)
    gates,targets=probe_host(command)
    for gate in gates:
        if gate["state"]!=_OBSERVED: emit({"ErrorKind":gate["kind"],"Error":gate["error"]});sys.exit(0)
    emit({"targets":targets})
elif action=="start":
    spawn("build");emit({"done":False})
elif action=="build":
    m={"lease":name,"instance":generation,"done":False,"file":work+"/data-"+name,"bytes":size}
    save(work+"/create.json",m)
    try:
        with open(m["file"],"xb") as f:
            s=os.fstat(f.fileno());m.update(Inode=s.st_ino,FileDev=s.st_dev);save(work+"/create.json",m)
            f.truncate(size)
        m["loop"]=command("losetup","--find","--show",m["file"]);save(work+"/create.json",m)
        s=os.stat(m["loop"]);m.update(LoopMajor=os.major(s.st_rdev),LoopMinor=os.minor(s.st_rdev));save(work+"/create.json",m)
        command("dmsetup","create","--verifyudev",name,"--uuid","TC-BLK-"+name,"--table","0 %d linear %s 0"%(size//512,m["loop"]))
        actual=int(command("blockdev","--getsize64","/dev/mapper/"+name))
        if actual!=size: raise RuntimeError("created mapping has another size")
    except Exception as e: m["Error"]=str(e)
    m["done"]=True;save(work+"/create.json",m)
elif action=="inspect": emit(load())
elif action=="file":
    m=load()
    if not m.get("done"): emit(m);sys.exit(0)
    if os.path.exists(m["file"]):
        if "Inode" not in m: raise RuntimeError("backing file ownership was not recorded")
        check_file(m)
    loops=associated(m["file"]) if os.path.exists(m["file"]) else []
    if len(loops)>1: raise RuntimeError("owned file has multiple loop associations")
    if loops:
        loop=loops[0].strip()
        if m.get("loop") and m["loop"]!=loop: raise RuntimeError("loop association identity changed")
        m["loop"]=loop;s=os.stat(loop);m.update(LoopMajor=os.major(s.st_rdev),LoopMinor=os.minor(s.st_rdev))
    m["Detached"]=not loops
    if os.path.exists("/dev/mapper/"+name):m["bytes"]=int(command("blockdev","--getsize64","/dev/mapper/"+name))
    emit(m)
elif action=="start-detach": spawn("detach",attempt);emit({"done":False})
elif action=="detach":
    r={"done":False,"attempt":attempt};save(detach_path,r)
    try:
        m=load();check_file(m);loops=associated(m["file"])
        if loops!=[m["loop"]]: raise RuntimeError("loop association changed before detach")
        holders=os.listdir("/sys/block/%s/holders"%os.path.basename(m["loop"]))
        if holders: raise RuntimeError("loop still has mapping holders")
        # The receipt records the detach command's completion. Polling
        # reads association separately, so a failed read cannot reset it.
        command("losetup","--detach",m["loop"])
    except Exception as e:r["Error"]=str(e)
    r["done"]=True;save(detach_path,r)
elif action=="detached":
    r=read(detach_path)
    if r.get("attempt",attempt)!=attempt: raise RuntimeError("detach manifest identity changed")
    if r.get("done") and not r.get("Error"):
        m=load();check_file(m);r["Detached"]=not associated(m["file"])
    emit(r)
elif action=="build-started": emit({"started":os.path.exists(work+"/build.started")})
elif action=="detach-started": emit({"started":os.path.exists(work+"/detach-"+attempt+".started")})
elif action=="unlink":
    m=load()
    if not os.path.lexists(m["file"]):emit({"done":True,"FileRemoved":True});sys.exit(0)
    if associated(m["file"]): raise RuntimeError("backing file still has a loop association")
    if os.path.lexists(m["file"]):check_file(m);os.unlink(m["file"])
    emit({"done":True,"FileRemoved":True})
else: raise SystemExit("unknown owner action")
