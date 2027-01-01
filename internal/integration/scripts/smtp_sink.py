PORT = int(sys.argv[1])
listener = None
def mode():
    try:
        with open(BASE + '/mode') as f:
            return f.read().strip()
    except FileNotFoundError:
        return 'accept'
def session(conn, peer):
    deny = mode() == 'deny-auth'
    stream = conn.makefile('rb')
    def reply(text):
        conn.sendall((text + '\r\n').encode())
    reply('220 tc-sink ESMTP')
    sender, recipients = '', []
    while True:
        line = stream.readline()
        if not line:
            return
        command = line.decode('utf-8', 'replace').rstrip('\r\n')
        verb = command.split(' ', 1)[0].upper()
        if verb == 'EHLO' and deny:
            reply('250-tc-sink')
            reply('250 AUTH PLAIN LOGIN')
        elif verb in ('EHLO', 'HELO'):
            reply('250 tc-sink')
        elif verb == 'AUTH':
            record({'event': 'auth', 'peer': peer, 'mechanism': command.split(' ')[1] if ' ' in command else ''})
            reply('535 5.7.8 Authentication credentials invalid')
        elif verb == 'MAIL':
            sender, recipients = command.split(':', 1)[1].strip(), []
            reply('250 OK')
        elif verb == 'RCPT':
            recipients.append(command.split(':', 1)[1].strip())
            reply('250 OK')
        elif verb == 'DATA':
            reply('354 End data with <CR><LF>.<CR><LF>')
            data = []
            while True:
                line = stream.readline()
                if not line:
                    return
                if line in (b'.\r\n', b'.\n'):
                    break
                if line.startswith(b'..'):
                    line = line[1:]
                data.append(line.decode('utf-8', 'replace').replace('\r\n', '\n'))
            record({'event': 'message', 'peer': peer, 'from': sender, 'to': recipients, 'data': ''.join(data)})
            reply('250 OK')
        elif verb in ('RSET', 'NOOP'):
            reply('250 OK')
        elif verb == 'QUIT':
            reply('221 Bye')
            return
        else:
            reply('502 Command not implemented')
def handle(conn, peer):
    try:
        session(conn, peer)
    except OSError:
        pass
    finally:
        conn.close()
def accept(sock):
    while True:
        try:
            conn, peer = sock.accept()
        except OSError:
            return
        threading.Thread(target=handle, args=(conn, peer[0]), daemon=True).start()
def open_listener():
    global listener
    listener = tcp_listener(PORT)
    threading.Thread(target=accept, args=(listener,), daemon=True).start()
def close_listener():
    global listener
    if listener is not None:
        try:
            listener.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        listener.close()
        listener = None
serve_receiver()
