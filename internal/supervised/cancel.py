import os,sys,time
def instance():
 try:
  with open("/proc/sys/kernel/random/boot_id","rb") as f: boot=f.read().strip()
  with open("/proc/1/stat","rb") as f: stat=f.read()
  return boot+b"/"+stat[stat.rindex(b")")+2:].split()[19]
 except (OSError,ValueError,IndexError): return b""
marker=sys.argv[1]; cancel_marker=marker+".cancel"; deadline=time.monotonic()+float(sys.argv[2])
os.makedirs(os.path.dirname(marker),mode=0o700,exist_ok=True)
try:
 fd=os.open(marker,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
 os.write(fd,b"claim"); os.close(fd)
 sys.exit(0)
except FileExistsError: pass
try:
 with open(marker,"rb") as f: owner=f.read()
except FileNotFoundError: sys.exit(0)
current=instance()
recorded=owner[4:-1] if owner.startswith(b"run ") and owner.endswith(b"\n") else b""
if owner==b"claim" or (recorded and current and recorded!=current): sys.exit(0)
os.close(os.open(cancel_marker,os.O_CREAT|os.O_WRONLY,0o600))
while os.path.exists(marker):
 if time.monotonic()>deadline: sys.exit(3)
 time.sleep(0.01)
try: os.unlink(cancel_marker)
except FileNotFoundError: pass
