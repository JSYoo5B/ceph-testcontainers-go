# Read only queue metadata and counts. Event bytes stay inside the gateway.
import json
import os
import struct
import sys

import rados

pool, namespace, queue = sys.argv[1:4]
CLS, PAGE, LIMIT = "2pc_queue", 128, 4 << 20


def call(io, method, body=b""):
    _, out = io.execute(queue, CLS, method, body, LIMIT)
    version, compat, size = struct.unpack_from("<BBI", out)
    if version != 1 or compat != 1 or len(out) != 6 + size:
        raise ValueError
    return out[6:]


def head(io):
    # Magic, encoded length, then the cls_queue_head prefix through queue_size.
    # Each versioned front/tail marker encodes generation before offset.
    raw = io.read(queue, 76, 0)
    magic, _, start, _, foff, _, toff, size = struct.unpack("<HQ6xQ6xQQ6xQQQ", raw)
    if magic != 0xDEAD or not (0 < start <= foff < size and start <= toff < size):
        raise ValueError
    return raw, (toff - foff if toff >= foff else size - foff + toff - start)


def entries(io):
    total, marker = 0, b""
    while True:
        # The v1 list request takes a page size and a start marker.
        op = struct.pack("<QI", PAGE, len(marker)) + marker
        out = call(io, "2pc_queue_list_entries", struct.pack("<BBI", 1, 1, len(op)) + op)
        truncated, size = struct.unpack_from("<?I", out)
        following = out[5:5 + size]
        count, = struct.unpack_from("<I", out, 5 + size)
        if count > PAGE or (count and len(out) <= 9 + size):
            raise ValueError
        total += count
        if not truncated:
            return total
        if not count or not following or following == marker:
            raise ValueError
        marker = following


try:
    cluster = rados.Rados(conffile="/etc/ceph/ceph.conf")
    cluster.connect(timeout=10)
    try:
        with cluster.open_ioctx(pool) as io:
            io.set_namespace(namespace)
            # A commit or removal moves a marker. Retry a moving view
            # within the command deadline. Reservations can change alone.
            while True:
                before, used = head(io)
                count = entries(io)
                reserved, = struct.unpack_from("<I", call(io, "2pc_queue_list_reservations"))
                if head(io)[0] == before:
                    break
        print(json.dumps({"Topic Stats": {"Reservations": reserved, "Size": used, "Entries": count}}))
    finally:
        cluster.shutdown()
except rados.Error as err:
    code = abs(err.errno or 5)
    sys.exit("read RGW queue: (%d) %s" % (code, os.strerror(code)))
except (ValueError, struct.error):
    sys.exit("unexpected RGW queue encoding")
