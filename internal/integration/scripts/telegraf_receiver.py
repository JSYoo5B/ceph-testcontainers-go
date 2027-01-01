UDP_PORT, TCP_PORT = int(sys.argv[1]), int(sys.argv[2])
sockets = {}
counter = [0]
def next_id():
    with _lock:
        counter[0] += 1
        return counter[0]
def record_unit(proto, peer, unit, data, error=''):
    if not error and not data.endswith(b'\n'):
        error = 'unterminated line'
    lines = []
    if not error:
        try:
            lines = data[:-1].decode('utf-8').split('\n')
        except UnicodeDecodeError as exc:
            error = str(exc)
    record({'proto': proto, 'peer': peer, 'unit': unit, 'size': len(data),
            'lines': lines, 'error': error})
def receive_udp(sock):
    while True:
        try:
            data, peer = sock.recvfrom(65535)
        except OSError:
            return
        # Linux shutdown can wake recvfrom without a peer. Empty datagrams still have one.
        if peer is None:
            return
        record_unit('udp', peer[0], next_id(), data)
def read_tcp(conn, peer):
    unit, data, error = next_id(), bytearray(), ''
    with conn:
        while True:
            try:
                chunk = conn.recv(65536)
            except OSError as exc:
                error = 'socket read: ' + str(exc)
                break
            if not chunk:
                break
            data.extend(chunk)
    if data or error:
        record_unit('tcp', peer, unit, data, error)
def accept_tcp(sock):
    while True:
        try:
            conn, peer = sock.accept()
        except OSError:
            return
        threading.Thread(target=read_tcp, args=(conn, peer[0]), daemon=True).start()
def open_listener():
    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp.bind(('', UDP_PORT))
    tcp = tcp_listener(TCP_PORT)
    sockets.update(udp=udp, tcp=tcp)
    threading.Thread(target=receive_udp, args=(udp,), daemon=True).start()
    threading.Thread(target=accept_tcp, args=(tcp,), daemon=True).start()
def close_listener():
    for sock in sockets.values():
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()
    sockets.clear()
serve_receiver()
