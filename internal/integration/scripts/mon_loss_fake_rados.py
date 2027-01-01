import json, os, time

STORE = os.environ["FAKE_STORE"]

def env(name, default=""): return os.environ.get(name, default)

class Error(Exception):
    def __init__(self, message, errno=None):
        super().__init__(message)
        self.errno = errno

class TimedOut(Error): pass
class PermissionDeniedError(Error): pass
class ObjectNotFound(Error): pass

def stage(mode):
    if mode == "timeout": raise TimedOut("timed out", errno=110)
    if mode == "refuse": raise PermissionDeniedError("denied", errno=13)
    if mode == "hang": time.sleep(300)

reads = [0]

class Entry:
    def __init__(self, key): self.key = key

class Ioctx:
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def close(self): pass
    def write_full(self, name, data):
        seq = int(name.rsplit("-w", 1)[1]) if name.startswith("mlc-") else -1
        target = os.path.join(STORE, name)
        def store(payload):
            with open(target, "wb") as f: f.write(payload)
        hit = str(seq) == env("FAKE_WRITE_SEQ")
        mode = env("FAKE_WRITE_MODE") if hit else ""
        if mode == "before": raise TimedOut("timed out", errno=110)
        if mode == "after": store(data); raise TimedOut("timed out", errno=110)
        if mode == "hang": time.sleep(300)
        if mode == "lose": return
        if mode == "corrupt": store(data[:-1] + b"?"); return
        store(data)
    def stat(self, name):
        try: return os.path.getsize(os.path.join(STORE, name)), None
        except FileNotFoundError: raise ObjectNotFound(name, errno=2)
    def read(self, name, length, offset):
        if name == "seed":
            reads[0] += 1
            if str(reads[0]) == env("FAKE_READ_NTH"):
                stage(env("FAKE_READ_MODE"))
                if env("FAKE_READ_MODE") == "corrupt":
                    with open(os.path.join(STORE, name), "rb") as f: return f.read(length)[:-1] + b"?"
        try:
            with open(os.path.join(STORE, name), "rb") as f: return f.read(length)
        except FileNotFoundError: raise ObjectNotFound(name, errno=2)
    def list_objects(self): return [Entry(n) for n in sorted(os.listdir(STORE))]

class Rados:
    def __init__(self, conffile=None, conf=None, **kw):
        with open(os.path.join(STORE, "..", "conf-%d.json" % os.getpid()), "w") as f: json.dump(conf, f)
    def connect(self): stage(env("FAKE_CONNECT"))
    def get_instance_id(self): return 4123
    def open_ioctx(self, pool):
        stage(env("FAKE_IOCTX"))
        return Ioctx()
    def shutdown(self): pass
