import ipaddress, json, signal, socket, sys, threading
signal.pthread_sigmask(signal.SIG_BLOCK, [signal.SIGTERM])
address, spec = sys.argv[1], json.loads(sys.argv[2])
banner = sys.argv[3].encode() if len(sys.argv) > 3 else None
wanted = [0] * spec if isinstance(spec, int) else spec
family = socket.AF_INET6 if ipaddress.ip_address(address).version == 6 else socket.AF_INET
sockets = []
for port in wanted:
    candidate = socket.socket(family, socket.SOCK_STREAM)
    if family == socket.AF_INET6:
        candidate.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
    if port:
        candidate.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    candidate.bind((address, port))
    candidate.listen(1)
    sockets.append(candidate)
def answer():
    while True:
        conn, _ = sockets[0].accept()
        try:
            conn.sendall(banner)
            conn.settimeout(2)
            conn.recv(1)
        except OSError:
            pass
        conn.close()
if banner is not None:
    threading.Thread(target=answer, daemon=True).start()
print('TC_CEPH_HOST_PORT_LEASE ' + json.dumps([candidate.getsockname()[1] for candidate in sockets]), flush=True)
signal.sigwait([signal.SIGTERM])
