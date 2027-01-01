import os,stat,subprocess,sys,shutil,traceback
op,store,saved,budget=sys.argv[1:]; budget=int(budget)
stage=saved+'.stage'; old=saved+'.old'
def remove(path):
 if os.path.lexists(path):
  if not stat.S_ISDIR(os.lstat(path).st_mode): raise RuntimeError('owned checkpoint path is not a directory')
  shutil.rmtree(path)
def check(root):
 total=4096
 if not stat.S_ISDIR(os.lstat(root).st_mode): raise RuntimeError('store is not a directory')
 for base,dirs,files in os.walk(root,followlinks=False):
  for name in dirs+files:
   p=os.path.join(base,name); s=os.lstat(p)
   if not (stat.S_ISDIR(s.st_mode) or stat.S_ISREG(s.st_mode)) or s.st_nlink>1 and stat.S_ISREG(s.st_mode): raise RuntimeError('store contains a link or special file')
   total+=4096+(s.st_size if stat.S_ISREG(s.st_mode) else 0)
   if total>budget: raise RuntimeError('checkpoint logical-byte budget exceeded')
 if total>budget: raise RuntimeError('checkpoint logical-byte budget exceeded')
def copy(source,target):
 check(source)
 subprocess.run(['cp','-a','--sparse=always','--reflink=never','--',source,target],check=True)
 check(target)
if op=='create':
 if os.path.lexists(saved): raise RuntimeError('checkpoint destination already exists')
 copy(store,saved)
elif op=='restore':
 touched=False
 try:
  check(saved); remove(stage); copy(saved,stage); remove(old)
  # Retain the original directory until the replacement has its final name.
  if os.path.lexists(store):
   live=os.lstat(store); touched=True
   try: os.rename(store,old)
   except OSError:
    now=os.lstat(store)
    touched=os.path.lexists(old) or (now.st_dev,now.st_ino)!=(live.st_dev,live.st_ino)
    raise
 except Exception:
  if touched: raise
  traceback.print_exc()
  shutil.rmtree(stage,ignore_errors=True)
  sys.exit(75)
 os.rename(stage,store)
 remove(old)
elif op=='close':
 for path in (stage,old,saved): remove(path)
else: raise RuntimeError('unknown checkpoint operation')
