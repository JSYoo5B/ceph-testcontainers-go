import base64,errno,json,os,select,signal,subprocess,sys,time
def instance():
 try:
  with open("/proc/sys/kernel/random/boot_id","rb") as f: boot=f.read().strip()
  with open("/proc/1/stat","rb") as f: stat=f.read()
  return boot+b"/"+stat[stat.rindex(b")")+2:].split()[19]
 except (OSError,ValueError,IndexError): return b""
limits=[int(sys.argv[1]),int(sys.argv[2])]; deadline=time.monotonic()+float(sys.argv[3])
if not all(hasattr(os, name) for name in ("waitid","P_PID","WEXITED","WNOHANG","WNOWAIT","killpg","setsid")):
 sys.exit(123)
marker=os.environ["TC_SUPERVISED"]; cancel_marker=marker+".cancel"
term_grace=float(os.environ.get("TC_SUPERVISED_TERM_GRACE","0")); deadline_signal=int(os.environ.get("TC_SUPERVISED_DEADLINE_SIGNAL","0"))
input_limit=int(os.environ.get("TC_SUPERVISED_INPUT","-1")); source_open=input_limit>=0; pending=bytearray(); received=0; delivered=0; input_eof=False; child_in=None
os.makedirs(os.path.dirname(marker),mode=0o700,exist_ok=True)
try: fd=os.open(marker,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
except FileExistsError:
 os.unlink(marker)
 sys.exit(0)
os.write(fd,b"run "+instance()+b"\n"); os.close(fd)
try:
 import ctypes
 ctypes.CDLL(None).prctl(36,1,0,0,0)
except Exception: pass
def reap_descendants(group):
 until=time.monotonic()+0.2
 while True:
  try:
   while os.waitpid(-1,os.WNOHANG)[0]: pass
  except ChildProcessError: return
  try: os.killpg(group,0)
  except OSError: return
  if time.monotonic()>=until: return
  time.sleep(0.005)
output=[bytearray(),bytearray()]; clipped=[False,False]; timed_out=False; group_signaled=False; launched=False; cleaned=False
def close_input(eof):
 global child_in,input_eof
 if child_in is None: return
 try: child_in.close()
 except OSError: pass
 child_in=None; input_eof=eof; pending.clear()
def read_input():
 global source_open,received
 data=os.read(0,32768)
 if not data: source_open=False
 else:
  received+=len(data)
  if child_in is not None: pending.extend(data)
 if not source_open and not pending: close_input(True)
def write_input():
 global delivered
 try: written=os.write(child_in.fileno(),pending)
 except BlockingIOError: return
 except BrokenPipeError:
  close_input(False)
  return
 delivered+=written; del pending[:written]
 if not source_open and not pending: close_input(True)
def pump(streams,timeout):
 readable=list(streams)+([0] if source_open else [])
 ready,writable,_=select.select(readable,[child_in] if child_in is not None and pending else [],[],timeout)
 if writable: write_input()
 if 0 in ready: read_input()
 return [stream for stream in ready if stream!=0]
def child_exited():
 return os.waitid(os.P_PID,p.pid,os.WEXITED|os.WNOHANG|os.WNOWAIT) is not None
def kill_owned_group(graceful=False):
 global group_signaled
 if group_signaled: return
 if graceful and term_grace>0:
  try:
   os.killpg(p.pid,signal.SIGTERM)
   stop=time.monotonic()+term_grace
   while time.monotonic()<stop:
    if child_exited():
     break
    time.sleep(0.01)
  except ProcessLookupError: pass
 try: os.killpg(p.pid,signal.SIGKILL)
 except ProcessLookupError: pass
 group_signaled=True
def take(stream):
 data=os.read(stream.fileno(),32768)
 if not data:
  del streams[stream]
  return
 channel=streams[stream]; room=len(data) if limits[channel]<0 else max(0,limits[channel]-len(output[channel]))
 output[channel].extend(data[:room]); clipped[channel]=clipped[channel] or len(data)>room
def stop_at_deadline():
 if deadline_signal<=0 or term_grace<=0:
  kill_owned_group(graceful=True)
  return
 try: os.killpg(p.pid,deadline_signal)
 except ProcessLookupError: pass
 stop=time.monotonic()+term_grace
 while time.monotonic()<stop and not child_exited():
  if not streams: time.sleep(0.01)
  for stream in (select.select(list(streams),[],[],0.01)[0] if streams else ()): take(stream)
 kill_owned_group()
 # The group is gone. A descendant that left it may keep a pipe open, and
 # may keep writing: read what is there until a fixed time, not until quiet.
 until=time.monotonic()+0.2
 while streams:
  remaining=until-time.monotonic()
  if remaining<=0: break
  ready=select.select(list(streams),[],[],remaining)[0]
  if not ready: break
  for stream in ready: take(stream)
def without_core():
 try:
  import resource
  resource.setrlimit(resource.RLIMIT_CORE,(0,0))
 except Exception: pass
try:
 try: p=subprocess.Popen(sys.argv[4:],stdin=subprocess.PIPE if source_open else None,stdout=subprocess.PIPE,stderr=subprocess.PIPE,start_new_session=True,preexec_fn=without_core if deadline_signal>0 else None)
 except OSError as e: sys.exit(120 if e.errno in (errno.ENOENT,errno.EACCES,errno.ENOEXEC,errno.ENOTDIR,errno.EISDIR,errno.ELOOP,errno.ENAMETOOLONG) else 122)
 launched=True
 if source_open:
  child_in=p.stdin; os.set_blocking(child_in.fileno(),False)
 streams={p.stdout:0,p.stderr:1}
 try:
  while streams:
   remaining=deadline-time.monotonic()
   if remaining<=0:
    timed_out=True
    stop_at_deadline()
    break
   if os.path.exists(cancel_marker):
    kill_owned_group(graceful=True)
    break
   for stream in (pump(streams,min(remaining,0.1)) if input_limit>=0 else select.select(list(streams),[],[],min(remaining,0.1))[0]): take(stream)
  # Observe exit without releasing the child's PID/PGID identity. Reaping or
  # Popen.poll() before group cleanup could signal a subsequently reused group.
  while not group_signaled:
   remaining=deadline-time.monotonic()
   if remaining<=0:
    timed_out=True
    stop_at_deadline()
    break
   if os.path.exists(cancel_marker):
    kill_owned_group(graceful=True)
    break
   if child_exited():
    break
   if input_limit>=0: pump((),min(remaining,0.01))
   else: time.sleep(min(remaining,0.01))
  kill_owned_group()
  code=p.wait()
 finally:
  kill_owned_group()
  p.wait()
  reap_descendants(p.pid)
  cleaned=True
  close_input(False)
  p.stdout.close()
  p.stderr.close()
finally:
 if launched and not cleaned: os._exit(121)
 for path in (marker,cancel_marker):
  try: os.unlink(path)
  except FileNotFoundError: pass
report={'schema_version':1,'stdout':base64.b64encode(output[0]).decode(),'stderr':base64.b64encode(output[1]).decode(),'exit_code':code,'timed_out':timed_out,'stdout_truncated':clipped[0],'stderr_truncated':clipped[1]}
if input_limit>=0: report.update(input_received=received,input_delivered=delivered,input_eof=input_eof)
print(json.dumps(report))
