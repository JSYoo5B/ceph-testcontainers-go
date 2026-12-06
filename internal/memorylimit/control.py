"""Guarded, generation-bound cgroup v2 memory operations."""
import json
import os
import pathlib
import sys

KEYS = ('memory.high', 'memory.max')


class Refusal(Exception):
    pass


def value(raw):
    text = raw.strip()
    if text != 'max' and (not text.isascii() or not text.isdigit() or str(int(text)) != text):
        raise ValueError('invalid memory controller value')
    return text


def restore_allowed(current, baseline, applied):
    return all(current[k] in (baseline[k], applied[k]) for k in applied)


def identity(pid, container):
    raw = pathlib.Path(f'/proc/{pid}/stat').read_text()
    start = raw[raw.rindex(')') + 2:].split()[19]
    membership = pathlib.Path(f'/proc/{pid}/cgroup').read_text().strip()
    if not membership.startswith('0::/') or '\n' in membership:
        raise Refusal('the target has no unified cgroup')
    path = membership[3:]
    if pathlib.PurePosixPath(path).name not in (container, 'docker-' + container + '.scope'):
        raise Refusal('the target is not in its own Docker cgroup')
    return dict(pid=pid, start=start, path=path)


def operate(request):
    ident = identity(request['pid'], request['container'])
    directory = '/sys/fs/cgroup' + ident['path']
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        ident['inode'] = os.fstat(fd).st_ino
        if request.get('identity') and ident != request['identity']:
            raise ValueError('the target cgroup generation changed')

        def read(name):
            with os.fdopen(os.open(name, os.O_RDONLY, dir_fd=fd)) as source:
                data = source.read(65537)
                if len(data) > 65536:
                    raise ValueError('oversized memory controller reading')
                return data

        def guard():
            if identity(request['pid'], request['container']) != {k: ident[k] for k in ('pid', 'start', 'path')} or os.stat(directory).st_ino != ident['inode']:
                raise ValueError('the target process or cgroup generation changed')

        if not all(os.path.exists(directory + '/' + k) for k in (*KEYS, 'memory.swap.max', 'memory.events.local')):
            raise Refusal('the target has no cgroup v2 memory controller')
        current = {k: value(read(k)) for k in KEYS}
        swap = value(read('memory.swap.max'))
        change = request.get('change', {})
        if any(k not in KEYS for k in change):
            raise ValueError('unknown memory controller key')
        if change:
            for key, raw in change.items():
                parsed = value(raw)
                if parsed != 'max' and int(parsed) % os.sysconf('SC_PAGE_SIZE'):
                    raise ValueError('memory limit is not page-aligned')
            baseline, applied = request['baseline'], request['applied']
            allowed = restore_allowed(current, baseline, applied) if request.get('restore') else all(current[k] == baseline[k] for k in change)
            if not allowed:
                raise ValueError('memory controls changed outside the lease')
            if swap != request['swap']:
                raise ValueError('memory swap setting changed outside the lease')
            # Restore max before high: remove the hard ceiling before releasing
            # reclaim pressure. Only selected keys are ever written.
            for key in reversed(KEYS):
                if key not in change:
                    continue
                guard()
                out = os.open(key, os.O_WRONLY, dir_fd=fd)
                try:
                    os.write(out, value(change[key]).encode())
                finally:
                    os.close(out)
                current[key] = value(read(key))
                if current[key] != change[key]:
                    raise ValueError('memory control did not retain its requested value')
        guard()
        events = {}
        for line in read('memory.events.local').splitlines():
            key, count = line.split()
            if key in events or not count.isascii() or not count.isdigit():
                raise ValueError('invalid memory.events.local')
            events[key] = int(count)
        if not {'high', 'max', 'oom', 'oom_kill'} <= events.keys():
            raise ValueError('incomplete memory.events.local')
        return dict(identity=ident, limits=current, swap=swap, current=int(value(read('memory.current'))), events=events, pressure=read('memory.pressure'))
    finally:
        os.close(fd)


def main():
    try:
        result = operate(json.loads(sys.argv[1]))
    except Refusal as exc:
        result = dict(unavailable=str(exc))
    except PermissionError:
        result = dict(unavailable='the engine denies access to the target memory cgroup')
    except (OSError, ValueError, KeyError) as exc:
        result = dict(error=str(exc))
    print(json.dumps(result))


if __name__ == '__main__':
    main()
