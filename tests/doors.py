#!/usr/bin/env python3
"""Magpie from outside, in both modes: the HTTP door (`magpie.door`)
reached by a plain client and by a second program through the verbs given
the door's URL; a log shared by a leader (`magpie.share`) and followed by
followers, and a server that lists files out of the log's directory; four
processes that write one log at once, and two of several threads each; a
door killed as it is written and read; a merge and a put ended at a cut
(`CROW_MAGPIE_CRASH`) and the log read whole after; the RESP door (`use magpie.redis`) and the Kafka door (`use
magpie.kafka`) by clients of this script's own; the Kafka door by the
pure-Python client too, where a Python with kafka-python 3.0.11 is at
hand (`CROW_KAFKA_PYTHON`, or this one), skipped otherwise. Each door is
sent requests that are none, and answers the next one.

Each program runs in a directory of its own with this repository's
package linked as crow_modules/magpie, as `crow install` would link it,
and one build folder is linked into them all, so the runtime a program
stands on is built once a run and not once a directory. A door runs in a
process group of its own, ended with the program `crow run` built.
Standard library only.

Usage: python3 tests/doors.py [path to crow]   (exits 1 on any failure)"""
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
PACKAGE = os.path.join(os.path.dirname(HERE), 'packages', 'magpie')
CROW = sys.argv[1] if len(sys.argv) > 1 else 'crow'
failures = []
built = None  # the build folder the directories share, made by main


def fresh(name):
    d = tempfile.mkdtemp(prefix=f'magpie-{name}-')
    os.makedirs(os.path.join(d, 'crow_modules'))
    os.symlink(PACKAGE, os.path.join(d, 'crow_modules', 'magpie'))
    if built is not None:
        os.makedirs(os.path.join(d, '.crow_build'))
        os.symlink(built, os.path.join(d, '.crow_build', 'target'))
    return d


def write(d, name, text):
    with open(os.path.join(d, name), 'w') as f:
        f.write(text)


def free_port():
    s = socket.socket()
    s.bind(('127.0.0.1', 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_for(port, secs, p=None):
    """Whether something listens on the port within the seconds; a program
    `p` that was to listen there and has ended is not waited for."""
    end = time.time() + secs
    while time.time() < end:
        try:
            socket.create_connection(('127.0.0.1', port), timeout=1).close()
            return True
        except OSError:
            if p is not None and p.poll() is not None:
                return False
            time.sleep(0.1)
    return False


def unheard(p, port):
    """Why a program was not heard on its port: what it said, if it has ended."""
    if p.poll() is None:
        return f'nothing listened on {port} in time'
    return f'the program ended with {p.returncode} before it listened on {port}: {p.stderr.read()[-400:]!r}'


def args_of(interpreted, file):
    return [CROW, 'run'] + (['-i'] if interpreted else []) + [file]


def run(d, interpreted, file, env=None):
    e = dict(os.environ, CROW_BUILD_PROFILE='dev')
    e.update(env or {})
    p = subprocess.run(args_of(interpreted, file), cwd=d, env=e, capture_output=True, text=True)
    return p.returncode, p.stdout, p.stderr


def start(d, interpreted, file):
    e = dict(os.environ, CROW_BUILD_PROFILE='dev')
    # its own session, so its group is its own: ending the group ends the
    # program `crow run` built with it
    return subprocess.Popen(args_of(interpreted, file), cwd=d, env=e, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, start_new_session=True)


def stop(p):
    try:
        os.killpg(p.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        # (gone already: macOS refuses a signal to a group whose last
        # program has ended)
        pass
    p.wait()


def check(name, ok, detail=''):
    if ok:
        print(f'  ok    {name}')
    else:
        failures.append(name)
        print(f'  FAIL  {name}\n        {detail}')


def mode(interpreted):
    return 'interpreted' if interpreted else 'compiled'


# ── the HTTP door ───────────────────────────────────────────────────

def http(port, method, target, body='', timeout=60):
    """One request by a plain client: the status and the body, or status 0
    where nothing was answered in `timeout` seconds."""
    s = socket.create_connection(('127.0.0.1', port), timeout=timeout)
    sent = body.encode()
    s.sendall(f'{method} {target} HTTP/1.1\r\nHost: x\r\nContent-Length: {len(sent)}\r\n\r\n'.encode() + sent)
    have = b''
    while True:
        try:
            chunk = s.recv(65536)
        except socket.timeout:
            s.close()
            return 0, f'no answer in {timeout} s'
        if not chunk:
            break
        have += chunk
        gap = have.find(b'\r\n\r\n')
        if gap >= 0:
            length = 0
            for line in have[:gap].decode('latin-1').split('\r\n'):
                if line.lower().startswith('content-length:'):
                    length = int(line.split(':', 1)[1].strip() or 0)
            if len(have) >= gap + 4 + length:
                break
    s.close()
    head, _, rest = have.partition(b'\r\n\r\n')
    parts = head.split(b' ')
    status = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
    return status, rest.decode('utf-8', 'replace')


def raw(port, data, timeout=30):
    """What a server sends back for some bytes, until it closes, it has
    sent one whole HTTP answer, or `timeout` seconds pass."""
    s = socket.create_connection(('127.0.0.1', port), timeout=timeout)
    have = b''
    try:
        s.sendall(data)
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            have += chunk
            gap = have.find(b'\r\n\r\n')
            if gap >= 0 and b'keep-alive' in have[:gap]:
                break
    except OSError:
        pass
    s.close()
    return have


# requests that are none, each with the status it is refused with: every
# one had stopped the door's program, or had been answered by nothing
NO_REQUESTS = [
    (b'POST /orders/head HTTP/1.1\r\nContent-Length: -100\r\n\r\n', 400),
    (b'POST /orders/head HTTP/1.1\r\nContent-Length: 9223372036854775807\r\n\r\n', 400),
    (b'POST /orders/head HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n', 501),
    (b'\r\n\r\n', 400),
    (b'POST /orders/head HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n&&', 400),
    # a method no verb is asked by, and a write asked by GET
    (b'DELETE /orders/latest HTTP/1.1\r\nConnection: close\r\n\r\n', 405),
    (b'GET /orders/merge HTTP/1.1\r\nConnection: close\r\n\r\n', 405),
    # a parameter misspelt, given twice, or no truth: each had been
    # passed over, the commit's rows written with nothing checked
    (b'POST /orders/commit?sen=0&columns=id&equal=9 HTTP/1.1\r\nConnection: close\r\nContent-Length: 10\r\n\r\n[{"id":9}]', 400),
    (b'POST /orders/commit?seen=0 HTTP/1.1\r\nConnection: close\r\nContent-Length: 10\r\n\r\n[{"id":9}]', 400),
    (b'GET /orders/since?form=1 HTTP/1.1\r\nConnection: close\r\n\r\n', 400),
    (b'GET /orders/lookup?on=id&equal=1&equal=2 HTTP/1.1\r\nConnection: close\r\n\r\n', 400),
    (b'POST /orders/merge HTTP/1.1\r\nConnection: close\r\nContent-Length: 9\r\n\r\nevery=yes', 400),
    (b'GET /orders/latest?equal=%zz HTTP/1.1\r\nConnection: close\r\n\r\n', 400),
    (b'GET /orders/nearest?column=e&vector=x HTTP/1.1\r\nConnection: close\r\n\r\n', 400),
    # a list that is none, a count past 64 bits, a number no int equals,
    # and groups that have no order
    (b'GET /orders/lookup?on=id&equal_json=5 HTTP/1.1\r\nConnection: close\r\n\r\n', 400),
    (b'POST /orders/batch?by_json=%7B%22a%22%3A1%7D HTTP/1.1\r\nConnection: close\r\nContent-Length: 10\r\n\r\n[{"id":7}]', 400),
    (b'GET /orders/since?from=99999999999999999999 HTTP/1.1\r\nConnection: close\r\n\r\n', 400),
    (b'GET /orders/lookup?on=qty&equal=1e400 HTTP/1.1\r\nConnection: close\r\n\r\n', 400),
    (b'GET /shapes/summary?by=e&of=id&how=sum HTTP/1.1\r\nConnection: close\r\n\r\n', 400),
    (b'POST /orders/batch HTTP/1.1\r\nConnection: close\r\nContent-Length: 3\r\n\r\n{]x', 400),
    (b'GET /' + b'a' * 70000, 431),
]

DOOR = "use magpie\n\nserved = magpie.door['store', {port}]\nlog[served]\n"
CLIENT = "use magpie\nuse frame\n\nd = 'http://127.0.0.1:{port}/orders'\nlog[magpie.head[d]]\nlog[magpie.batch[d, frame.new[id = [3], qty = [30]]]]\nlog[magpie.latest[d].qty]\nlog[magpie.lookup[d, ['id'], ['2'], ['qty']].qty]\nlog[magpie.latest[d, equal = ['3']].qty]\nlog[magpie.summary[d, [], ['qty'], ['sum']].qty_sum]\nlog[magpie.since[d, 1, 2].qty]\nlog[magpie.put[d, frame.new[id = [4], qty = [40]]]]\nlog[magpie.sync[d] gte 1]\nlog[len[magpie.merge[d]] gt 0]\nlog[magpie.batches[d].form]\nv = magpie.verify[d]\nlog['`v.files` `v.summed` `v.bytes eq magpie.metrics[d].bytes`']\nlog[magpie.lookup[d, ['nosuch'], ['1']].kind]\ne = 'http://127.0.0.1:{port}/notes'\nlog[magpie.batch[e, frame.new[id = [1, 2], note = ['red, green', 'the tables']], by = ['id'], stem = true]]\nlog[magpie.batch[e, frame.new[id = [1], note = ['blue']]]]\nlog[len[magpie.merge[e, every = true]] gt 0]\nlog[len[magpie.scan[e]]]\nlog[magpie.lookup[e, ['note'], ['red, green']].id]\nlog[magpie.search[e, 'note', ['red, green']].id]\nlog[magpie.search[e, 'note', ['table']].id]\nfor none in [magpie.latest[e, equal = ['9']], magpie.lookup[e, ['note'], ['no such']], magpie.since[e, 90], magpie.search[e, 'note', ['nowhere']]]\n    log['`len[none]` `none.columns`']\n"

# rows sent to a log by its URL and the same rows written to one in a
# directory: moments, numbers JSON has none for, columns without a value,
# a log's name no URL has the characters for; a query too long for a head
KINDS = """use magpie
use frame
use sys
use magpie.fileformat
use magpie.columnchunk

u = 'http://127.0.0.1:{port}/by url/é'
early = moment[1700000000.25]
late = moment[1700000009.5]
f = frame.new[id = [1, 2, 3], at = [early, late, early], px = [1.0, 2.0, 1.0 / 0.0], note = ['a', '', 'c'], e = [[1.0, 0.0], [0.5, 0.0 / 0.0], [0.0, 1.0]]]
g = frame.new[id = [4, 5]]
for name in ['at', 'px', 'note', 'e']
    g.`name` = fileformat.missing_column[cell_kind[f.`name`], 0, 2]
for rows in [f, g]
    log[magpie.put[u, rows, by = ['id'], time = 'at'] eq magpie.put['kept', rows, by = ['id'], time = 'at']]
log[magpie.commit[u, frame.head[f, 1], seen = 9, columns = ['id'], equal = ['1']] eq magpie.commit['kept', frame.head[f, 1], seen = 9, columns = ['id'], equal = ['1']]]
log[magpie.sync[u] eq magpie.sync['kept']]
a = magpie.scan['store/by url/é']
b = magpie.scan['kept']
for name in b.columns
    x = a.`name`
    y = b.`name`
    cells = columnchunk.chunk[x, 0, 6, false]
    log['`name` `cell_kind[x]` `cell_kind[x] eq cell_kind[y] and same[cells, columnchunk.chunk[y, 0, 6, false]]`']
labels = frame.new[id = [1, 5, 9], at = [late, late, late], when = [early, early, early]]
log[frame_json[magpie.prior[u, labels, ['px', 'note']]] eq frame_json[magpie.prior['kept', labels, ['px', 'note']]]]
wide = []
for i in range[3072]
    wide = push[wide, 0.0123456789 * (i % 7) + 0.1]
rows = frame.new[id = [1]]
rows.e = [wide]
log[magpie.batch['http://127.0.0.1:{port}/wide', rows, by = ['id']]]
log[magpie.nearest['http://127.0.0.1:{port}/wide', 'e', wide].id]
"""


def http_door(interpreted):
    name = f'the verbs reach the {mode(interpreted)} door over HTTP'
    d = fresh('door')
    port = free_port()
    write(d, 'door.co', DOOR.replace('{port}', str(port)))
    door = start(d, interpreted, 'door.co')
    try:
        if not wait_for(port, 60 if interpreted else 600, door):
            return check(name, False, unheard(door, port))
        got = [
            http(port, 'POST', '/orders/batch?by=id', '[{"id": 1, "qty": 10}, {"id": 2, "qty": 20}]') == (200, '0'),
            http(port, 'GET', '/orders/head') == (200, '1'),
        ]
        status, body = http(port, 'GET', '/orders/lookup?on=id&equal=2&columns=qty')
        got.append(status == 200 and '20' in body)
        got.append(http(port, 'GET', '/orders/lookup?on=id&equal=9') == (200, '[]'))
        got.append(http(port, 'GET', '/orders/lookup?on=id&equal=9&empty=columns') == (200, '{"columns":[{"_pos":0,"id":0,"qty":0}]}'))
        got += [http(port, 'GET', t)[0] == 404 for t in ('/orders/nosuch', '/head', '/../orders/head')]
        if not all(got):
            return check(name, False, f'the plain client: {got}')
        # a refused verb is answered at once, 400 and why — a lookup of a
        # column no file holds, a log that is not there, a commit's
        # conflict — where it had been answered by nothing: a client
        # waited until its own time ran out (Crow's request: ten minutes)
        refused = [
            http(port, 'GET', '/orders/lookup?on=nosuch&equal=1', timeout=10),
            http(port, 'GET', '/nolog/head', timeout=10),
            http(port, 'POST', '/orders/commit?seen=-1&columns=id&equal=2', '[{"id": 2, "qty": 21}]', timeout=10),
        ]
        wanted = ('nosuch', 'no log at', 'conflict: id = 2 was written')
        if not all(status == 400 and want in body for (status, body), want in zip(refused, wanted)):
            return check(name, False, f'a refused verb: {refused}')
        # an as-of join of rows that hold every column of the log is those
        # rows (it had ended the door)
        made = http(port, 'POST', '/shapes/batch?by=id&time=at', '[{"id": 1, "at": 5, "e": [1.0, 0.0]}, {"id": 2, "at": 6, "e": [0.0, 1.0]}]')
        whole_row = http(port, 'POST', '/shapes/prior', '[{"id": 1, "at": 9, "e": [2.0, 2.0]}]')
        if made != (200, '0') or whole_row != (200, '[{"at":9,"e":[2.0,2.0],"id":1}]'):
            return check(name, False, f'a join of whole rows: {made}, {whole_row}')
        # rows are read in the kinds the log holds, or the request names: a
        # time as text, a price without a fraction, a value no row has; and
        # so are a label's key and time
        ticks = [
            http(port, 'POST', '/ticks/batch?by=id&time=at&kinds=px:float,note:text', '[{"id": 1, "at": "2026-01-01T09:30", "px": 10, "note": null, "unsaid": null}]'),
            http(port, 'POST', '/ticks/put', '[{"id": 2, "at": "2026-01-02", "px": 11.5, "note": "x"}, {"id": 3.0, "at": null, "px": 12, "note": null}]'),
            http(port, 'GET', '/ticks/latest'),
            http(port, 'POST', '/ticks/prior?columns=px', '[{"id": "2", "at": "2026-01-05"}, {"id": 3, "at": "2026-01-05"}]'),
            http(port, 'POST', '/ticks/put', '[{"id": 4, "at": "soon"}]'),
        ]
        told = [
            (200, '0'),
            (200, '1'),
            (200, '[{"_pos":0,"at":"2026-01-01T09:30:00Z","id":1,"note":null,"px":10.0},{"_pos":1,"at":"2026-01-02","id":2,"note":"x","px":11.5},{"_pos":2,"at":null,"id":3,"note":null,"px":12.0}]'),
            (200, '[{"at":"2026-01-05","id":"2","px":11.5},{"at":"2026-01-05","id":"3","px":null}]'),
            (400, '{"error":"batch: column \'at\' holds \'soon\', which is no moment in ISO 8601 (\'2026-07-14T13:30:00Z\')"}'),
        ]
        if ticks != told:
            return check(name, False, f'rows in the log\'s kinds: {ticks}, wanted {told}')
        # what is no request is refused, and the door answers the next
        for sent, want in NO_REQUESTS:
            got = raw(port, sent)
            if not got.startswith(b'HTTP/1.1 %d ' % want) or http(port, 'GET', '/orders/head') != (200, '1'):
                return check(name, False, f'{sent[:80]!r} answered {got[:200]!r}, wanted {want}; the door ended with {door.poll()}')
        # two requests in one packet are answered in turn
        s = socket.create_connection(('127.0.0.1', port), timeout=30)
        s.sendall(b'GET /orders/head HTTP/1.1\r\n\r\nGET /orders/nosuch HTTP/1.1\r\nConnection: close\r\n\r\n')
        both = b''
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            both += chunk
        s.close()
        if both.count(b'HTTP/1.1 ') != 2 or not both.startswith(b'HTTP/1.1 200 ') or b'HTTP/1.1 404 ' not in both:
            return check(name, False, f'two requests in one packet: {both!r}')
        # a HEAD is answered by its GET's head alone, so the next answer of
        # the connection is the next request's; and a client that waits to
        # be told before it sends a body is told, once
        s = socket.create_connection(('127.0.0.1', port), timeout=30)
        s.sendall(b'HEAD /orders/latest HTTP/1.1\r\n\r\nGET /orders/head HTTP/1.1\r\n\r\n')
        both = b''
        while not both.endswith(b'\r\n\r\n1'):
            chunk = s.recv(65536)
            if not chunk:
                break
            both += chunk
        bare = both.split(b'\r\n\r\n')
        if len(bare) != 3 or not bare[1].startswith(b'HTTP/1.1 200 ') or b'Content-Length: 2\r' in bare[0] or bare[2] != b'1':
            return check(name, False, f'a HEAD, then a GET: {both!r}')
        for rows in (b'[]', b'[ ]'):
            s.sendall(b'POST /orders/batch HTTP/1.1\r\nExpect: 100-continue\r\nContent-Length: %d\r\n\r\n' % len(rows))
            told = s.recv(65536)
            s.sendall(rows)
            after = s.recv(65536)
            if told != b'HTTP/1.1 100 Continue\r\n\r\n' or not after.startswith(b'HTTP/1.1 400 '):
                return check(name, False, f'a client that waits to be told: {told!r}, then {after!r}')
        s.close()
        # a second program, through the verbs given the URL, in the other mode
        write(d, 'client.co', CLIENT.replace('{port}', str(port)))
        code, out, err = run(d, not interpreted, 'client.co')
        want = "1\n2\n[10, 20, 30]\n[20]\n[30]\n[60]\n[20, 30]\n3\ntrue\ntrue\n['segment']\n[1] [1] true\nmagpie\n0\n2\ntrue\n3\n[1]\n[1]\n[2]\n0 ['_pos', 'id', 'note']\n0 ['_pos', 'id', 'note']\n0 []\n0 ['_pos', 'id', 'note', 'score']\n"
        check(name, out == want, f'the client printed {out!r}, wanted {want!r}: {err[-400:]}')
        write(d, 'kinds.co', KINDS.replace('{port}', str(port)))
        code, out, err = run(d, not interpreted, 'kinds.co')
        want = 'true\ntrue\ntrue\ntrue\nid int true\nat moment true\npx float true\nnote text true\ne vector true\n_pos int true\ntrue\n0\n[1]\n'
        check(f'rows sent by URL are the rows a directory holds ({mode(interpreted)} door)', out == want, f'the client printed {out!r}, wanted {want!r}: {err[-600:]}')
    finally:
        stop(door)
        shutil.rmtree(d, ignore_errors=True)


# ── a log shared and followed ──────────────────────────────────────

SHARE = "use magpie\nuse frame\n\nfirst = magpie.batch['log', frame.new[id = [1, 2], qty = [10, 20]], by = ['id']]\nsecond = magpie.batch['log', frame.new[id = [2, 3], qty = [25, 30]], by = ['id']]\nserved = magpie.share['log', {port}]\nlog[served]\n"
FOLLOW = "use magpie\nuse frame\nuse sys\n\ngot = magpie.follow['copy', '127.0.0.1', {port}]\nlog[got]\nlog[magpie.latest['copy'].qty]\nlog[magpie.head['copy']]\nagain = magpie.follow['copy', '127.0.0.1', {port}]\nlog[again]\nheld = 'copy/000000000001.batch'\nhalf = store[held, slice[file[held], 0, 40]]\nhealed = magpie.follow['copy', '127.0.0.1', {port}]\nlog[healed]\nlog[magpie.latest['copy'].qty]\n"


def shared(leader_interpreted):
    leader = fresh('leader')
    port = free_port()
    write(leader, 'share.co', SHARE.replace('{port}', str(port)))
    door = start(leader, leader_interpreted, 'share.co')
    try:
        if not wait_for(port, 60 if leader_interpreted else 600, door):
            return check(f'a log shared by the {mode(leader_interpreted)} leader', False, unheard(door, port))
        for follower_interpreted in (True, False):
            name = f'the {mode(follower_interpreted)} follower takes the log the {mode(leader_interpreted)} leader shares'
            follower = fresh('follower')
            write(follower, 'follow.co', FOLLOW.replace('{port}', str(port)))
            code, out, err = run(follower, follower_interpreted, 'follow.co')
            # two batches and the manifest come first; the manifest alone
            # comes again, and with it a batch held in half
            check(name, out == '3\n[10, 25, 30]\n3\n1\n2\n[10, 25, 30]\n', f'printed {out!r}: {err[-400:]}')
            shutil.rmtree(follower, ignore_errors=True)
    finally:
        stop(door)
        shutil.rmtree(leader, ignore_errors=True)


def astray(interpreted):
    """A server that lists a file out of the log's directory is refused,
    and nothing is written there: the names it sent had been taken for
    paths as they were. One that counts past 64 bits — its files, or a
    file's bytes — is refused too: it had ended the follower's program."""
    name = f'a server that answers as no log does is refused ({mode(interpreted)})'
    d = fresh('astray')
    l = socket.socket()
    l.bind(('127.0.0.1', 0))
    l.listen(4)
    port = l.getsockname()[1]

    many = b'9' * 20
    listings = [b'2\n000000000000.batch 4\n../astray 4\n', many + b'\n', b'1\n000000000000.batch 4\n']

    def serve():
        for listing in listings:
            try:
                c, _ = l.accept()
            except OSError:
                return
            try:
                c.recv(4096)
                c.sendall(listing)
                while c.recv(4096):
                    c.sendall(many + b'\nhey!')
            except OSError:
                pass
            c.close()

    threading.Thread(target=serve, daemon=True).start()
    try:
        write(d, 'follow.co', "use magpie\n\nfor i in range[3]\n    got = magpie.follow['copy', '127.0.0.1', {port}]\n    log[got.reason]\nlog[exists['astray']]\n".replace('{port}', str(port)))
        code, out, err = run(d, interpreted, 'follow.co')
        said = f"following '127.0.0.1:{port}': "
        want = f"{said}the server listed '../astray', which is no file of a log\n{said}the server answered no listing of a log\n{said}the log's server answered no file for '000000000000.batch'\nfalse\n"
        check(name, code == 0 and out == want and not os.path.exists(os.path.join(d, 'astray')), f'{code} {out!r}, wanted {want!r}: {err[-400:]}')
    finally:
        l.close()
        shutil.rmtree(d, ignore_errors=True)


def damaged_follow(interpreted):
    """A leader's batch with a byte changed on the disk takes no place in a
    follower's directory: the pass is refused, naming it, and the copy
    stays the log up to it. Once the leader's file is mended the follower
    has the rest. (The damaged file had been taken, and read there.)"""
    name = f'a follower takes no damaged file from its leader ({mode(interpreted)})'
    d = fresh('damaged-follow')
    port = free_port()
    write(d, 'share.co', SHARE.replace('{port}', str(port)))
    write(d, 'follow.co', "use magpie\n\ngot = magpie.follow['copy', '127.0.0.1', {port}]\nlog['`got.ok` `got.reason`']\nlog[sort[ls['copy']]]\ntop = magpie.head['copy']\nsound = magpie.verify['copy']\nlog['`top` `sound.ok`']\n".replace('{port}', str(port)))
    door = start(d, interpreted, 'share.co')
    try:
        if not wait_for(port, 60 if interpreted else 600, door):
            return check(name, False, unheard(door, port))
        path = os.path.join(d, 'log', '000000000001.batch')
        good = open(path, 'rb').read()
        with open(path, 'wb') as f:
            f.write(good[:20] + bytes([good[20] ^ 1]) + good[21:])
        first = run(d, interpreted, 'follow.co')
        with open(path, 'wb') as f:
            f.write(good)
        second = run(d, interpreted, 'follow.co')
        said = f"false following '127.0.0.1:{port}': magpie: '000000000001.batch' is damaged: its "
        want = "['000000000000.batch', 'manifest']\n1 true\n"
        check(name, first[1].startswith(said) and first[1].endswith(want) and second[1] == "true \n['000000000000.batch', '000000000001.batch', 'manifest']\n3 true\n", f'{first}, then {second}')
    finally:
        stop(door)
        shutil.rmtree(d, ignore_errors=True)


def folded_follow(interpreted):
    """A leader that merges between its answer to `list` and the file it is
    asked for says the file is gone, and the follower's pass goes on from
    a new listing: it had ended with an error, as of a server that is
    down."""
    name = f'a follower goes on where the leader merges beside it ({mode(interpreted)})'
    d = fresh('folded-follow')
    l = socket.socket()
    l.bind(('127.0.0.1', 0))
    l.listen(1)
    port = l.getsockname()[1]
    asked = []

    def serve():
        try:
            c, _ = l.accept()
        except OSError:
            return
        held = b''
        while True:
            while b'\n' not in held:
                more = c.recv(4096)
                if not more:
                    return c.close()
                held += more
            line, held = held.split(b'\n', 1)
            said = line.decode()
            asked.append(said)
            if said == 'list':
                at = os.path.join(d, 'early' if asked.count('list') == 1 else 'log')
                names = sorted(n for n in os.listdir(at) if n.endswith(('.batch', '.segment'))) + ['manifest']
                c.sendall(f'{len(names)}\n'.encode() + b''.join(f'{n} {os.path.getsize(os.path.join(at, n))}\n'.encode() for n in names))
            else:
                # (the merge comes after the manifest was asked for)
                path = os.path.join(d, 'early' if len(asked) == 2 else 'log', said[4:])
                if os.path.exists(path):
                    data = open(path, 'rb').read()
                    c.sendall(f'{len(data)}\n'.encode() + data)
                else:
                    c.sendall(b'gone\n')

    try:
        write(d, 'grows.co', GROWS)
        code, out, err = run(d, True, 'grows.co')
        if code != 0:
            return check(name, False, f'the log was not written: {err[-400:]}')
        threading.Thread(target=serve, daemon=True).start()
        write(d, 'keeps.co', KEEPS_UP.replace('{port}', str(port)).replace("['copy', 'copy', 'copy', 'copy', 'copy', 'late', 'late']", "['copy']"))
        code, out, err = run(d, interpreted, 'keeps.co')
        gone = [a for a in asked if a.endswith('.batch') and not os.path.exists(os.path.join(d, 'log', a[4:]))]
        check(name, out == 'true: 0 to 11, 12 rows\n' and len(gone) == 1 and asked.count('list') == 2, f'printed {out!r}, asked {asked}: {err[-400:]}')
    finally:
        l.close()
        shutil.rmtree(d, ignore_errors=True)


GROWS = "use magpie\nuse frame\n\nfn two[n]\n    return magpie.batch['log', frame.new[id = [n * 2, n * 2 + 1], qty = [n, n]], by = ['id']]\n\nfor n in range[2]\n    b = two[n]\nearly = shell['cp -R log early']\nfor n in range[2, 4]\n    b = two[n]\nm = magpie.merge['log']\nfor n in range[4, 6]\n    b = two[n]\nlog[len[magpie.batches['log']]]\n"
KEEPS_UP = "use magpie\nuse frame\n\nfn seen[dir]\n    rows = magpie.since[dir, 0]\n    if not rows.ok\n        return rows.reason\n    at = sort[rows, '_pos']._pos\n    return '`at[0]` to `at[len[at] - 1]`, `len[at]` rows'\n\nfor dir in ['copy', 'copy', 'copy', 'copy', 'copy', 'late', 'late']\n    got = magpie.follow[dir, '127.0.0.1', {port}]\n    said = seen[dir]\n    log['`got.ok`: `said`']\n"


def cut_follow(interpreted):
    """A follower whose passes are cut short, the connection closed after a
    file or two, holds the log up to some position after each, no row
    missing before it: the batches written after a merge had come before
    the manifest that names the merge's segment, and a reader by position
    went past the rows between. A first pass cut before the manifest came
    is told as a log that lacks it."""
    name = f'a follower cut short holds the log up to a position ({mode(interpreted)})'
    d = fresh('cut-follow')
    l = socket.socket()
    l.bind(('127.0.0.1', 0))
    l.listen(4)
    port = l.getsockname()[1]
    # the log each connection is served, and how many files before it is closed
    passes = [('early', 99), ('log', 1), ('log', 1), ('log', 2), ('log', 99), ('log', 1), ('log', 99)]

    def serve():
        for folder, files in passes:
            try:
                c, _ = l.accept()
            except OSError:
                return
            at = os.path.join(d, folder)
            held = b''
            try:
                while True:
                    while b'\n' not in held:
                        more = c.recv(4096)
                        if not more:
                            raise OSError('closed')
                        held += more
                    line, held = held.split(b'\n', 1)
                    if line == b'list':
                        # as a leader lists them: a segment, the batches after it, the manifest
                        names = sorted((n for n in os.listdir(at) if not n.startswith('.')), key=lambda n: (n == 'manifest', not n.startswith('S'), n))
                        c.sendall(f'{len(names)}\n'.encode() + b''.join(f'{n} {os.path.getsize(os.path.join(at, n))}\n'.encode() for n in names))
                        continue
                    if files == 0:
                        break
                    files -= 1
                    with open(os.path.join(at, line.decode()[4:]), 'rb') as f:
                        data = f.read()
                    c.sendall(f'{len(data)}\n'.encode() + data)
            except OSError:
                pass
            c.close()

    try:
        write(d, 'grows.co', GROWS)
        code, out, err = run(d, True, 'grows.co')
        if code != 0 or out != '3\n':
            return check(name, False, f'the log: {code} {out!r} {err[-400:]}')
        threading.Thread(target=serve, daemon=True).start()
        write(d, 'keeps_up.co', KEEPS_UP.replace('{port}', str(port)))
        code, out, err = run(d, interpreted, 'keeps_up.co')
        want = "true: 0 to 3, 4 rows\nfalse: 0 to 3, 4 rows\nfalse: 0 to 7, 8 rows\nfalse: 0 to 9, 10 rows\ntrue: 0 to 11, 12 rows\nfalse: magpie: the manifest of 'late' is missing: 'S000000000001.segment' there holds rows that no batch does\ntrue: 0 to 11, 12 rows\n"
        check(name, code == 0 and out == want, f'{code} {out!r}, wanted {want!r}: {err[-400:]}')
    finally:
        l.close()
        shutil.rmtree(d, ignore_errors=True)


# ── one log written by several processes ────────────────────────────

FIRST_ROW = "use magpie\nuse frame\n\nfirst = magpie.batch['log', frame.new[id = ['x'], what = ['count'], n = [0]], by = ['id']]\nlog[first]\n"
COUNTS = "use magpie\nuse frame\n\nwho = args[][0]\ndone = 0\nfor i in range[2000]\n    if done lt 10\n        a = magpie.latest['log', equal = ['x']]\n        n = 0\n        n = int[a.n[0]] + 1\n        seen = -1\n        seen = int[a._pos[0]]\n        column = 'id'\n        value = 'x'\n        if n % 2 eq 0\n            column = 'what'\n            value = 'count'\n        c = magpie.commit['log', frame.new[id = ['x'], what = ['count'], n = [n]], seen = seen, columns = [column], equal = [value]]\n        if c.ok\n            done = done + 1\n            p = magpie.put['log', frame.new[id = ['`who` `done`'], what = ['put'], n = [done]]]\nlog[magpie.sync['log'] gt 0]\nlog[done]\n"
COUNTED = "use magpie\nuse frame\n\nrows = magpie.since['log', 0]\nlog[len[rows]]\nlog[sort[rows, '_pos']._pos eq range[81]]\nlog[magpie.latest['log', equal = ['x']].n]\nlog[len[magpie.latest['log']]]\n"


def counted(interpreted):
    """Four processes that write one log at once: each counts one key up
    ten times by commits over what it read, half of them read by the key
    and half by another column, and puts a row of its own after each. No
    count is lost, no two rows share a position and every put row is
    there: two had taken one batch number's positions, and a process that
    had written answered the key from its own image, stale for good."""
    name = f'four processes that write one log lose no count and no row ({mode(interpreted)})'
    d = fresh('count')
    try:
        write(d, 'first.co', FIRST_ROW)
        write(d, 'counts.co', COUNTS)
        write(d, 'counted.co', COUNTED)
        code, out, err = run(d, True, 'first.co')
        if code != 0:
            return check(name, False, f'the first row: {code} {out!r} {err[-400:]}')
        command = args_of(True, 'counts.co')
        if not interpreted:
            made = subprocess.run([CROW, 'build', 'counts.co'], cwd=d, env=dict(os.environ, CROW_BUILD_PROFILE='dev'), capture_output=True, text=True)
            if made.returncode != 0:
                return check(name, False, f'the build: {made.returncode} {made.stderr[-600:]}')
            command = [os.path.join(d, 'counts')]
        writers = [subprocess.Popen(command + [f'w{i}'], cwd=d, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for i in range(4)]
        said = [(p.communicate(), p.returncode) for p in writers]
        if any(code != 0 or out != 'true\n10\n' for (out, _), code in said):
            return check(name, False, f'a writer: {said!r}'[:1200])
        code, out, err = run(d, True, 'counted.co')
        want = '81\ntrue\n[40]\n41\n'
        check(name, code == 0 and out == want, f'{code} {out!r}, wanted {want!r}: {err[-400:]}')
    finally:
        shutil.rmtree(d, ignore_errors=True)


BESIDE = "use magpie\nuse frame\n\nfn round_of[i]\n    ids = []\n    ats = []\n    ns = []\n    words = []\n    es = []\n    for k in range[20]\n        ids = push[ids, k]\n        ats = push[ats, i]\n        ns = push[ns, i]\n        words = push[words, 'row `k` of round `i`']\n        es = push[es, [float[k], 1.0]]\n    return frame.new[id = ids, at = ats, n = ns, word = words, e = es]\n\nfn odd[f, many, least]\n    if len[f] ne many\n        return '`len[f]` rows, not `many`'\n    for i in range[many]\n        if f.n[i] ne f.n[0] or f.n[i] lt least\n            return 'a row of round `f.n[i]` beside `f.n[0]`, round `least` read before'\n    return ''\n\nwho = args[][0]\nif who eq 'first'\n    b = magpie.batch['log', round_of[0], by = ['id'], time = 'at']\n    log[b.ok]\nif who eq 'writer'\n    for i in range[1, 121]\n        b = magpie.batch['log', round_of[i]]\n        if not b.ok\n            log['a batch: `b.reason`']\n        if i % 2 eq 0\n            m = magpie.merge['log']\n            if not m.ok\n                log['a merge: `m.reason`']\n    w = write['end', 'yes']\nif who eq 'reader'\n    rounds = 0\n    least = 0\n    labels = frame.new[id = [3, 11], at = [1000, 1000]]\n    while not exists['end'] and rounds lt 100000\n        rounds = rounds + 1\n        a = magpie.latest['log']\n        if not a.ok\n            log['latest: `a.reason`']\n        else\n            why = odd[a, 20, least]\n            if len[why] gt 0\n                log['latest: `why`']\n            else\n                least = a.n[0] + 0\n            s = magpie.since['log', a._pos[0] + 0]\n            if not s.ok\n                log['since: `s.reason`']\n            else\n                if len[s] lt 20\n                    log['since: `len[s]` rows']\n        r = magpie.latest['log', lo = '5', hi = '9']\n        if not r.ok\n            log['latest of a range: `r.reason`']\n        else\n            why = odd[r, 5, least]\n            if len[why] gt 0\n                log['latest of a range: `why`']\n        g = magpie.summary['log', ['id'], ['n'], ['max']]\n        if not g.ok\n            log['summary: `g.reason`']\n        else\n            why = odd[frame.new[n = g.n_max], 20, least]\n            if len[why] gt 0\n                log['summary: `why`']\n        x = magpie.lookup['log', ['id'], ['7']]\n        if not x.ok\n            log['lookup: `x.reason`']\n        else\n            if len[x] eq 0\n                log['lookup: no rows']\n            else\n                if x.n[len[x] - 1] lt least\n                    log['lookup: round `x.n[len[x] - 1]` after `least`']\n        j = magpie.prior['log', labels, ['n']]\n        if not j.ok\n            log['prior: `j.reason`']\n        else\n            why = odd[j, 2, least]\n            if len[why] gt 0\n                log['prior: `why`']\n        h = magpie.search['log', 'word', ['round'], 5]\n        if not h.ok\n            log['search: `h.reason`']\n        else\n            if len[h] ne 5\n                log['search: `len[h]` rows']\n        c = magpie.nearest['log', 'e', [3.0, 1.0], 4]\n        if not c.ok\n            log['nearest: `c.reason`']\n        else\n            if len[c] ne 4\n                log['nearest: `len[c]` rows']\n        o = magpie.latest['log', equal = ['7']]\n        if not o.ok\n            log['latest of one key: `o.reason`']\n        else\n            why = odd[o, 1, least]\n            if len[why] gt 0\n                log['latest of one key: `why`']\n        t = magpie.metrics['log']\n        if not t.ok\n            log['metrics: `t.reason`']\n    if rounds lt 5\n        log['only `rounds` rounds read']\nif who ne 'first'\n    log['ended']\n"


def beside(interpreted):
    """Two processes that read a log by every verb while a third writes it
    and merges after every second batch: no read is refused, and each is
    the log as it was at one moment, no older than the read before. A
    merge removes the files it folded, so a read may find one gone and
    lists the files again: `latest` over a range of keys had not, and was
    refused."""
    name = f'readers beside a writer that merges are answered whole ({mode(interpreted)})'
    d = fresh('beside')
    try:
        write(d, 'beside.co', BESIDE)
        command = args_of(True, 'beside.co')
        first = subprocess.run(command + ['first'], cwd=d, capture_output=True, text=True)
        if first.returncode != 0 or first.stdout != 'true\n':
            return check(name, False, f'the first rows: {first.returncode} {first.stdout!r} {first.stderr[-400:]}')
        if not interpreted:
            made = subprocess.run([CROW, 'build', 'beside.co'], cwd=d, env=dict(os.environ, CROW_BUILD_PROFILE='dev'), capture_output=True, text=True)
            if made.returncode != 0:
                return check(name, False, f'the build: {made.returncode} {made.stderr[-600:]}')
            command = [os.path.join(d, 'beside')]
        parts = [subprocess.Popen(command + [who], cwd=d, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for who in ('writer', 'reader', 'reader')]
        said = [(p.communicate(), p.returncode) for p in parts]
        check(name, all(code == 0 and out == 'ended\n' for (out, _), code in said), f'the writer and the readers: {said!r}'[:1200])
    finally:
        shutil.rmtree(d, ignore_errors=True)


THREADS = '''use magpie
use frame
use memory

struct Done [n]

fn counted_up[who, key]
    won = 0
    was = 0
    at = -1
    while won lt 40
        a = magpie.latest['log', equal = [key]]
        if not a.ok
            log['latest: `a.reason`']
            return won
        was = int[a.n[0]]
        at = int[a._pos[0]]
        c = magpie.commit['log', frame.new[id = [key], n = [was + 1]], seen = at, columns = ['id'], equal = [key]]
        if c.ok
            won = won + 1
        else
            if not starts[c.reason, 'conflict:']
                log['commit: `c.reason`']
                return won
    return won

fn counts[who]
    won = counted_up[who, 'x']
    remember['counts', Done[1]]
    return won

fn counts_too[who]
    won = counted_up[who, 'x']
    remember['counts_too', Done[1]]
    return won

fn puts[who]
    for i in range[100]
        id = '`who` `i`'
        p = magpie.put['log', frame.new[id = [id], n = [i]]]
        if not p.ok
            log['put: `p.reason`']
        r = magpie.lookup['log', ['id'], [id]]
        if not r.ok
            log['lookup: `r.reason`']
        else
            if len[r] ne 1
                log['`id` is not found after its put']
        sleep[1]
    remember['puts', Done[1]]
    return 0

fn merges[who]
    for i in range[10]
        m = magpie.merge['log', every = true]
        if not m.ok
            log['merge: `m.reason`']
        sleep[30]
    remember['merges', Done[1]]
    return 0

fn over[]
    n = 0
    for part in ['counts', 'counts_too', 'puts', 'merges']
        n = n + recall[part, Done[0]].n
    return n eq 4

--- the rows after a position that are at theirs for good, in the two ways
--- there are: a tail, and a window up to the last one that is
fn fresh[who, at]
    if who eq 'a'
        return magpie.tail['log', at, 0.0]
    top = magpie.settled['log']
    if top gt at
        return magpie.since['log', at + 1, top]
    return frame.new[]

fn reads[who]
    at = -1
    ended = false
    while not ended
        ended = over[]
        rows = fresh[who, at]
        if not rows.ok
            log['a read by position: `rows.reason`']
        else
            for i in range[len[rows]]
                log['saw `rows._pos[i]` `rows.id[i]` `rows.n[i]`']
                at = int[rows._pos[i]]
        sleep[1]
    remember['reads', Done[1]]
    return 0

who = args[][0]
if who eq 'rows'
    rows = magpie.since['log', 0]
    for i in range[len[rows]]
        log['`rows._pos[i]` `rows.id[i]` `rows.n[i]`']
else
    later[counts, who]
    later[counts_too, who]
    later[puts, who]
    later[merges, who]
    later[reads, who]
    while recall['reads', Done[0]].n eq 0
        sleep[10]
    log[magpie.sync['log'] gt 0]
'''


def threads_beside():
    """Two programs that write one log at once, each by several threads:
    two that count one key up by commits, one that puts rows and looks
    each up at once, one that merges, one that follows the log by position
    (`tail` in the one program, `since` up to `settled` in the other).
    No count is lost or counted too far, a row put is found, and every
    row stays at the position it was read at. A commit's rows had been
    shown before they were in the log, a put's in no listing while
    another program's file took their place, and rows still pending
    answered by `tail` before the other's moved them."""
    name = 'two programs of several threads each write one log and read it by position (compiled)'
    d = fresh('threads')
    try:
        write(d, 'first.co', "use magpie\nuse frame\n\nfirst = magpie.batch['log', frame.new[id = ['x'], n = [0]], by = ['id']]\nlog[first]\n")
        write(d, 'threads.co', THREADS)
        code, out, err = run(d, True, 'first.co')
        if code != 0:
            return check(name, False, f'the first row: {code} {out!r} {err[-400:]}')
        made = subprocess.run([CROW, 'build', 'threads.co'], cwd=d, env=dict(os.environ, CROW_BUILD_PROFILE='dev'), capture_output=True, text=True)
        if made.returncode != 0:
            return check(name, False, f'the build: {made.returncode} {made.stderr[-600:]}')
        command = [os.path.join(d, 'threads')]
        parts = [subprocess.Popen(command + [who], cwd=d, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for who in ('a', 'b')]
        said = [(p.communicate(), p.returncode) for p in parts]
        held = subprocess.run(command + ['rows'], cwd=d, capture_output=True, text=True).stdout.splitlines()
        wrong = []
        for (out, err), code in said:
            lines = out.splitlines()
            saw = [line[4:] for line in lines if line.startswith('saw ')]
            told = [line for line in lines if not line.startswith('saw ')]
            if code != 0 or told != ['true']:
                wrong.append(f'{code} {told[:4]} {err[-200:]}')
            if len(saw) < 180 or saw != held[:len(saw)]:
                other = [line for line in saw if line not in held]
                wrong.append(f'{len(saw)} rows read, {len(other)} of them not where they are now: {other[:3]}')
        counts = [int(line.split()[2]) for line in held if line.split()[1] == 'x']
        if counts != list(range(161)):
            wrong.append(f'the key counted {len(counts) - 1} times to {counts[-1:]}, not 160')
        if len(held) != 361:
            wrong.append(f'{len(held)} rows, not 361')
        check(name, not wrong, f'{wrong}'[:1200])
    finally:
        shutil.rmtree(d, ignore_errors=True)


FOLDS = "use magpie\nuse frame\n\nif args[][0] eq 'writer'\n    for i in range[60]\n        b = magpie.batch['log', frame.new[id = ['`i`'], what = ['batch'], n = [i]]]\n        if not b.ok\n            log['a batch: `b.reason`']\n    w = write['end', 'yes']\nelse\n    for i in range[20000]\n        if not exists['end']\n            m = magpie.merge['log']\n            if not m.ok\n                if 'while this one ran' not in m.reason\n                    log['a merge: `m.reason`']\n            sleep[1]\nlog['ended']\n"
FOLDED = "use magpie\nuse frame\n\nrows = magpie.since['log', 0]\nlog[len[rows]]\nlog[sort[rows, '_pos']._pos eq range[61]]\nm = magpie.merge['log']\nlog[m.ok]\nb = magpie.batches['log']\nlog[len[b[b.form eq 'batch']]]\nlog[len[magpie.latest['log']]]\n"


def folded(interpreted):
    """Two processes that merge one log at once, over and over, while a
    third writes it: every row is there at the end, and a merge is refused
    for nothing but the other's. Each had removed the segment the other
    had placed and not listed yet, and the log could be neither read nor
    written after."""
    name = f'two processes that merge one log at once lose none of its rows ({mode(interpreted)})'
    d = fresh('folds')
    try:
        write(d, 'first.co', FIRST_ROW)
        write(d, 'folds.co', FOLDS)
        write(d, 'folded.co', FOLDED)
        code, out, err = run(d, True, 'first.co')
        if code != 0:
            return check(name, False, f'the first row: {code} {out!r} {err[-400:]}')
        command = args_of(True, 'folds.co')
        if not interpreted:
            made = subprocess.run([CROW, 'build', 'folds.co'], cwd=d, env=dict(os.environ, CROW_BUILD_PROFILE='dev'), capture_output=True, text=True)
            if made.returncode != 0:
                return check(name, False, f'the build: {made.returncode} {made.stderr[-600:]}')
            command = [os.path.join(d, 'folds')]
        parts = [subprocess.Popen(command + [who], cwd=d, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for who in ('writer', 'one', 'two')]
        said = [(p.communicate(), p.returncode) for p in parts]
        if any(code != 0 or out != 'ended\n' for (out, _), code in said):
            return check(name, False, f'the writer and the two that merge: {said!r}'[:1200])
        code, out, err = run(d, True, 'folded.co')
        want = '61\ntrue\ntrue\n0\n61\n'
        check(name, code == 0 and out == want, f'{code} {out!r}, wanted {want!r}: {err[-400:]}')
    finally:
        shutil.rmtree(d, ignore_errors=True)


# ── a write the disk refuses ────────────────────────────────────────

REFUSED = "use magpie\nuse frame\n\nfn wrote[n]\n    b = magpie.batch['log', frame.new[id = [n], qty = [n * 10]], by = ['id']]\n    return b.ok\n\nlog[wrote[1]]\nshut = shell['chmod 555 log']\nlog[wrote[2]]\nlog[magpie.latest['log'].id]\nsleep[1200]\nlog[magpie.latest['log'].id]\nopened = shell['chmod 755 log']\nlog[wrote[3]]\nlog[magpie.latest['log'].id]\nlog[wrote[4]]\nlog[magpie.sync['log'] gt 0]\nlog[magpie.latest['log'].id]\n"
AFTER_REFUSED = "use magpie\n\nlog[magpie.since['log', 0].id]\nlog[magpie.latest['log'].qty]\n"


def refused(interpreted):
    """A batch refused because the disk takes no file is in no read after,
    then or once the disk takes files again, and the write after it is
    kept: a compiled program had flushed the refused rows a moment later
    and let the next batch's go."""
    name = f'a batch the disk refuses comes back in no read and costs no later one ({mode(interpreted)})'
    if os.geteuid() == 0:
        print(f'  skip  {name}: root writes where no one may')
        return
    d = fresh('refused')
    try:
        write(d, 'refused.co', REFUSED)
        write(d, 'after.co', AFTER_REFUSED)
        code, out, err = run(d, interpreted, 'refused.co')
        want = 'true\nfalse\n[1]\n[1]\ntrue\n[1, 3]\ntrue\ntrue\n[1, 3, 4]\n'
        if code != 0 or out != want:
            return check(name, False, f'{code} {out!r}, wanted {want!r}: {err[-400:]}')
        code, out, err = run(d, True, 'after.co')
        check(name, code == 0 and out == '[1, 3, 4]\n[10, 30, 40]\n', f'read by another program: {code} {out!r}: {err[-400:]}')
    finally:
        subprocess.run(['chmod', '-R', 'u+w', d])
        shutil.rmtree(d, ignore_errors=True)


PLACED = '''use magpie
use frame

log[magpie.batch['log', frame.new[id = [1], qty = [10], at = [5]], by = ['id'], time = 'at']]
shut = shell['chmod 555 log']
log[magpie.put['log', frame.new[id = [2], qty = [20], at = [6]]]]
log[magpie.lookup['log', ['id'], ['2']].qty]
log[magpie.latest['log', equal = ['2']].qty]
log[magpie.latest['log'].id]
log[magpie.batches['log'].form]
log[magpie.head['log']]
log[magpie.since['log', 0].id]
log[magpie.scan['log'].id]
log[magpie.metrics['log'].head]
log[magpie.summary['log', [], ['qty'], ['sum']].qty_sum]
log[magpie.prior['log', frame.new[id = [2], at = [7]], ['qty']].qty]
log[magpie.settled['log']]
log[len[magpie.tail['log', 0, 0.05]]]
opened = shell['chmod 755 log']
log[magpie.settled['log']]
log[magpie.tail['log', 0, 0.0].id]
log[magpie.batches['log'].form]
'''


def placed(interpreted):
    """A row put is in every read at once, also where the disk takes no
    file; `settled` and `tail`, which a consumer goes on from, answer it
    once it is on the disk and not before: its place is its own for good
    then."""
    name = f'a row put is in every read at once, and in `tail` once it is on the disk ({mode(interpreted)})'
    if os.geteuid() == 0:
        print(f'  skip  {name}: root writes where no one may')
        return
    d = fresh('placed')
    try:
        write(d, 'placed.co', PLACED)
        code, out, err = run(d, interpreted, 'placed.co')
        want = "0\n1\n[20]\n[20]\n[1, 2]\n['pending', 'batch']\n1\n[1, 2]\n[1, 2]\n[1]\n[30]\n[20]\n0\n0\n1\n[2]\n['batch', 'batch']\n"
        check(name, code == 0 and out == want, f'{code} {out!r}, wanted {want!r}: {err[-400:]}')
    finally:
        subprocess.run(['chmod', '-R', 'u+w', d])
        shutil.rmtree(d, ignore_errors=True)


# ── a merge or a put ended at a cut ─────────────────────────────────

CRASH = "use magpie\nuse frame\n\na = magpie.batch['log', frame.new[id = [1, 2], qty = [10, 20]], by = ['id']]\nb = magpie.batch['log', frame.new[id = [2, 3], qty = [25, 30]]]\nc = magpie.batch['log', frame.new[id = [1], qty = [15]]]\nlog[magpie.head['log']]\nm = magpie.merge['log']\nlog['merged: `m`']\n"
AFTER_CRASH = "use magpie\nuse frame\n\nb = magpie.batches['log']\nlog[b.form]\nlog[magpie.latest['log'].qty]\nlog[magpie.head['log']]\nm = magpie.merge['log']\nlog[len[m] gt 0]\nafter = magpie.batches['log']\nlog[after.form]\nlog[magpie.latest['log'].qty]\nlog[magpie.lookup['log', ['id'], ['2']].qty]\nlog[magpie.batch['log', frame.new[id = [4], qty = [40]]]]\n"
CUT = "use magpie\nuse frame\n\na = magpie.batch['log', frame.new[id = [1, 2], qty = [10, 20]], by = ['id']]\nlog[a]\nb = magpie.put['log', frame.new[id = [3], qty = [30]]]\nlog[magpie.since['log', 0].qty]\nlog['past the cut']\n"
AFTER_CUT = "use magpie\nuse frame\n\nlog[magpie.batches['log'].form]\nlog[magpie.since['log', 0].qty]\nlog[magpie.head['log']]\nlog[magpie.put['log', frame.new[id = [4], qty = [40]]]]\nlog[magpie.sync['log']]\nlog[magpie.latest['log'].qty]\n"


def files_in(d, *ends):
    return [n for n in os.listdir(os.path.join(d, 'log')) if n.endswith(ends)]


def cut_merge(interpreted, step):
    """A merge ended at each of its cuts — after the segments are placed
    and before the manifest is switched (`placed`), and after the switch,
    before the inputs are removed (`listed`) — leaves a log the next read
    and the next merge answer whole."""
    name = f'a merge ended at `{step}` ({mode(interpreted)}) leaves a log read whole'
    d = fresh('crash')
    try:
        write(d, 'crash.co', CRASH)
        code, out, err = run(d, interpreted, 'crash.co', {'CROW_MAGPIE_CRASH': step})
        if code != 3 or out != '4\n':
            return check(name, False, f'the cut ends the process with 3, nothing past it printed: {code} {out!r} {err[-400:]}')
        if len(files_in(d, '.segment')) != 1:
            return check(name, False, f'the segment was placed before either cut: {files_in(d, ".segment")}')
        write(d, 'after.co', AFTER_CRASH)
        code, out, err = run(d, True, 'after.co')
        forms = "['batch', 'batch', 'batch']" if step == 'placed' else "['segment', 'stale', 'stale', 'stale']"
        merged = 'true' if step == 'placed' else 'false'
        want = f"{forms}\n[25, 30, 15]\n4\n{merged}\n['segment']\n[25, 30, 15]\n[25]\n5\n"
        if code != 0 or out != want:
            return check(name, False, f'after the cut: {code} {out!r}, wanted {want!r}: {err[-400:]}')
        check(name, len(files_in(d, '.segment', '.batch')) == 2, f'one segment and the batch written after: {files_in(d, ".segment", ".batch")}')
    finally:
        shutil.rmtree(d, ignore_errors=True)


def cut_claim(interpreted):
    """A process ended while it holds the claim on a log's manifest keeps
    nobody from the log: the next merge finds it gone and goes on, two
    seconds after. Where another program has its number since (this one's,
    here), the claim counts until it is a minute old, and the merge waits
    for that."""
    name = f'a claim left by a process that is gone ({mode(interpreted)}) holds up no merge for good'
    d = fresh('claim')
    try:
        write(d, 'first.co', CRASH.split('log[magpie.head')[0])
        write(d, 'merges.co', "use magpie\n\nm = magpie.merge['log']\nlog[len[m] gt 0]\n")
        # (the merge's own time, not the program's, which a busy machine
        # may take a minute to start)
        write(d, 'after.co', AFTER_CRASH.replace("m = magpie.merge['log']\n", "began = float[now[]]\nm = magpie.merge['log']\nlog[float[now[]] - began lt 40.0]\n"))
        code, out, err = run(d, True, 'first.co')
        if code != 0:
            return check(name, False, f'the log: {code} {out!r} {err[-400:]}')
        code, out, err = run(d, interpreted, 'merges.co', {'CROW_MAGPIE_CRASH': 'claimed'})
        left = [n for n in files_in(d, '.part') if n.startswith('.changing.')]
        if code != 3 or len(left) != 1:
            return check(name, False, f'the cut ends the process with 3 and leaves its claim: {code} {left} {out!r} {err[-400:]}')
        # the claim as it would stand where the number is this program's
        # by now, 57 seconds old
        machine = left[0][len('.changing.'):].rsplit('.', 3)[0]
        ours = os.path.join(d, 'log', f'.changing.{machine}.01234567.{os.getpid()}.part')
        shutil.copy(os.path.join(d, 'log', left[0]), ours)
        os.utime(ours, (time.time() - 57, time.time() - 57))
        code, out, err = run(d, True, 'after.co')
        want = "['batch', 'batch', 'batch']\n[25, 30, 15]\n4\ntrue\ntrue\n['segment']\n[25, 30, 15]\n[25]\n5\n"
        if code != 0 or out != want:
            return check(name, False, f'after the cut: {code} {out!r}, wanted {want!r}: {err[-400:]}')
        left = files_in(d, '.part')
        check(name, not any(n.startswith('.changing.') for n in left) and len(files_in(d, '.segment', '.batch')) == 2, f'the claims gone, and one segment and the batch written after: {left} {files_in(d, ".segment", ".batch")}')
    finally:
        shutil.rmtree(d, ignore_errors=True)


def cut_put(interpreted):
    """A put is visible to its process at once and durable at the flush: a
    process ended after a put and before the flush loses that put's rows,
    and keeps every row a `batch` or a `sync` had flushed."""
    name = f'a put ended before its flush is lost, the flushed rows stay ({mode(interpreted)})'
    d = fresh('pending')
    try:
        write(d, 'cut.co', CUT)
        code, out, err = run(d, interpreted, 'cut.co', {'CROW_MAGPIE_CRASH': 'pending:2'})
        if code != 3 or out != '0\n':
            return check(name, False, f'the batch answered, the put did not: {code} {out!r} {err[-400:]}')
        write(d, 'after.co', AFTER_CUT)
        code, out, err = run(d, True, 'after.co')
        want = "['batch']\n[10, 20]\n1\n2\n3\n[10, 20, 40]\n"
        check(name, code == 0 and out == want, f'{code} {out!r}, wanted {want!r}: {err[-400:]}')
    finally:
        shutil.rmtree(d, ignore_errors=True)


def killed_door():
    """A door killed at its work, a client that puts and a consumer that
    reads by position at it: every row the consumer has read is in the log
    at its position after, so the consumer goes on from there and misses
    none. Rows put had been read before they were on the disk, and the
    first rows written after the restart, given the same positions, were
    never read."""
    name = 'a consumer of a door that is killed misses no row written after (compiled)'
    d = fresh('killed')
    door = None
    try:
        port = free_port()
        write(d, 'door.co', f"use magpie\n\nserved = magpie.door['.', {port}]\n")
        write(d, 'first.co', "use magpie\nuse frame\n\nfirst = magpie.batch['log', frame.new[id = ['first'], n = [0]], by = ['id']]\nlog[first]\n")
        code, out, err = run(d, True, 'first.co')
        if code != 0:
            return check(name, False, f'the first row: {code} {out!r} {err[-400:]}')
        made = subprocess.run([CROW, 'build', 'door.co'], cwd=d, env=dict(os.environ, CROW_BUILD_PROFILE='dev'), capture_output=True, text=True)
        if made.returncode != 0:
            return check(name, False, f'the build: {made.returncode} {made.stderr[-600:]}')
        seen = {}
        for trial in range(4):
            door = subprocess.Popen([os.path.join(d, 'door')], cwd=d, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
            if not wait_for(port, 30):
                return check(name, False, 'the door does not answer')
            _, body = http(port, 'GET', '/log/since?from=0')
            held = {row['_pos']: row['id'] for row in json.loads(body)}
            lost = [at for at in seen if held.get(at) != seen[at]]
            if lost:
                return check(name, False, f'{len(lost)} rows read by position {min(lost)} and after are not there after the door was killed, of {len(seen)} read')
            ended = threading.Event()

            def puts():
                i = 0
                while not ended.is_set():
                    try:
                        http(port, 'POST', '/log/put', json.dumps([{'id': f'{trial} {i}', 'n': i}]), 5)
                    except OSError:
                        return
                    i += 1

            def reads():
                while not ended.is_set():
                    try:
                        code, body = http(port, 'GET', f'/log/since?from={max(seen, default=-1) + 1}', timeout=5)
                        rows = json.loads(body) if code == 200 else []
                    except (OSError, ValueError):
                        return  # (an answer cut short is none)
                    for row in rows:
                        seen[row['_pos']] = row['id']

            clients = [threading.Thread(target=puts), threading.Thread(target=reads)]
            for c in clients:
                c.start()
            time.sleep(0.5 + 0.03 * trial)
            stop(door)
            ended.set()
            for c in clients:
                c.join()
        check(name, len(seen) > 20, f'only {len(seen)} rows read')
    finally:
        if door is not None:
            stop(door)
        shutil.rmtree(d, ignore_errors=True)


# ── the RESP door ───────────────────────────────────────────────────

def whole(b):
    """How many bytes one whole reply takes, none where it is not whole yet."""
    end = b.find(b'\r\n')
    if end < 0:
        return None
    kind = b[:1]
    if kind in (b'+', b'-', b':'):
        return end + 2
    if kind == b'$':
        n = int(b[1:end])
        if n < 0:
            return end + 2
        total = end + 2 + n + 2
        return total if len(b) >= total else None
    if kind == b'*':
        at = end + 2
        for _ in range(max(int(b[1:end]), 0)):
            took = whole(b[at:])
            if took is None:
                return None
            at += took
        return at
    return None


def ask(s, words):
    req = f'*{len(words)}\r\n' + ''.join(f'${len(w.encode())}\r\n{w}\r\n' for w in words)
    s.sendall(req.encode())
    have = b''
    while True:
        chunk = s.recv(4096)
        if not chunk:
            break
        have += chunk
        if whole(have) is not None:
            break
    return have.decode('utf-8', 'replace')


REDIS = "use magpie.redis\n\nserved = redis.serve['store', {port}]\nlog[served]\n"


def redis_door(interpreted):
    name = f'a Redis client speaks to the {mode(interpreted)} door'
    d = fresh('redis')
    port = free_port()
    write(d, 'door.co', REDIS.replace('{port}', str(port)))
    door = start(d, interpreted, 'door.co')
    try:
        if not wait_for(port, 60 if interpreted else 600, door):
            return check(name, False, unheard(door, port))
        s = socket.create_connection(('127.0.0.1', port), timeout=30)
        said = [
            (['PING'], '+PONG\r\n'),
            (['SET', 'greeting', 'hello world'], '+OK\r\n'),
            (['GET', 'greeting'], '$11\r\nhello world\r\n'),
            (['GET', 'nothing'], '$-1\r\n'),
            (['INCR', 'hits'], ':1\r\n'),
            (['INCRBY', 'hits', '41'], ':42\r\n'),
            (['MSET', 'a', '1', 'b', '2'], '+OK\r\n'),
            (['MGET', 'a', 'b', 'c'], '*3\r\n$1\r\n1\r\n$1\r\n2\r\n$-1\r\n'),
            (['DEL', 'a'], ':1\r\n'),
            (['EXISTS', 'a', 'b'], ':1\r\n'),
            (['XADD', 'events', '*', 'kind', 'click', 'page', '/'], '$3\r\n0-1\r\n'),
            (['XADD', 'events', '*', 'kind', 'view'], '$3\r\n1-1\r\n'),
            (['XLEN', 'events'], ':2\r\n'),
            # (from `0`, the first entry too: its id was `0-0`, which is
            # what a client passes to say it has read none)
            (['XREAD', 'STREAMS', 'events', '0'], '*1\r\n*2\r\n$6\r\nevents\r\n*2\r\n*2\r\n$3\r\n0-1\r\n*4\r\n$4\r\nkind\r\n$5\r\nclick\r\n$4\r\npage\r\n$1\r\n/\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$4\r\nkind\r\n$4\r\nview\r\n'),
            (['XREAD', 'STREAMS', 'events', '0-1'], '*1\r\n*2\r\n$6\r\nevents\r\n*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$4\r\nkind\r\n$4\r\nview\r\n'),
            (['SET', 'greeting', 'other', 'NX'], '$-1\r\n'),
            (['GET', 'greeting'], '$11\r\nhello world\r\n'),
        ]
        for words, want in said:
            got = ask(s, words)
            if got != want:
                return check(name, False, f'{words} answered {got!r}, wanted {want!r}')
        # an entry added while the disk takes no file has its id at once,
        # and a reader has the entry once it is on the disk, where the id is
        # its own for good (root writes where no one may)
        if os.geteuid() != 0:
            held = os.path.join(d, 'store', 'events')
            os.chmod(held, 0o555)
            try:
                got = [ask(s, words) for words in (['XADD', 'events', '*', 'kind', 'late'], ['XLEN', 'events'], ['XREAD', 'STREAMS', 'events', '1-1'])]
            finally:
                os.chmod(held, 0o755)
            got += [ask(s, words) for words in (['XLEN', 'events'], ['XREAD', 'STREAMS', 'events', '1-1'])]
            want = ['$3\r\n2-1\r\n', ':2\r\n', '*-1\r\n', ':3\r\n', '*1\r\n*2\r\n$6\r\nevents\r\n*1\r\n*2\r\n$3\r\n2-1\r\n*2\r\n$4\r\nkind\r\n$4\r\nlate\r\n']
            if got != want:
                return check(name, False, f'an entry the disk does not take yet: {got!r}, wanted {want!r}')
        # an option the door does not keep, a name that is a path and a
        # request that is none are refused; the door answers the next
        for words in (['SET', 'greeting', 'x', 'EX', '5'], ['XADD', '../up', '*', 'f', 'v']):
            got = ask(s, words)
            if not got.startswith('-ERR'):
                return check(name, False, f'{words} answered {got!r}, wanted a refusal')
        for sent in (b'*1\r\n$-5\r\nPING\r\n', b'*1\r\n\r\nPING\r\n', b'*1\r\n$9223372036854775807\r\nPING\r\n'):
            got = raw(port, sent)
            if not got.startswith(b'-ERR') or ask(s, ['PING']) != '+PONG\r\n':
                return check(name, False, f'{sent!r} answered {got!r}; the door ended with {door.poll()}')
        if os.path.exists(os.path.join(d, 'up')):
            return check(name, False, 'a stream was written outside the store')
        # requests sent ahead of their answers are answered in turn
        s.sendall(b''.join(b'*2\r\n$4\r\nINCR\r\n$4\r\nmany\r\n' for _ in range(50)))
        want = b''.join(b':%d\r\n' % (i + 1) for i in range(50))
        have = b''
        while len(have) < len(want):
            chunk = s.recv(4096)
            if not chunk:
                break
            have += chunk
        if have != want:
            return check(name, False, f'fifty requests sent at once answered {have[:200]!r}')
        ask(s, ['DEL', 'many'])
        # a second connection sees the same store
        t = socket.create_connection(('127.0.0.1', port), timeout=30)
        got = (ask(t, ['GET', 'hits']), ask(t, ['DBSIZE']))
        check(name, got == ('$2\r\n42\r\n', ':3\r\n'), f'the second connection: {got!r}')
    finally:
        stop(door)
        shutil.rmtree(d, ignore_errors=True)


# ── the Kafka door ─────────────────────────────────────────────────

KAFKA = "use magpie.kafka\n\nserved = kafka.serve['magpie', {port}]\nlog[served]\n"


def kafka_ask(s, api, version, body, number=7):
    """One request of the Kafka protocol by bytes: the answer's body past
    its correlation number, none where the connection was closed."""
    sent = struct.pack('>hhih', api, version, number, 1) + b'x' + body
    s.sendall(struct.pack('>i', len(sent)) + sent)
    have = b''
    while len(have) < 4 or len(have) < 4 + struct.unpack('>i', have[:4])[0]:
        chunk = s.recv(65536)
        if not chunk:
            return None
        have += chunk
    return have[8:] if struct.unpack('>i', have[4:8])[0] == number else None


def kafka_wire(interpreted):
    """The Kafka door by bytes: a topic made, a request that is none (which
    had stopped the door's program), and a topic whose name is a path."""
    name = f'the {mode(interpreted)} Kafka door answers past a request that is none'
    d = fresh('kafka-wire')
    port = free_port()
    write(d, 'door.co', KAFKA.replace('{port}', str(port)))
    door = start(d, interpreted, 'door.co')
    try:
        if not wait_for(port, 60 if interpreted else 600, door):
            return check(name, False, unheard(door, port))
        s = socket.create_connection(('127.0.0.1', port), timeout=30)
        named = kafka_ask(s, 3, 0, struct.pack('>i', 1) + b'\0\3one')
        if named is None or b'\0\3one' not in named:
            return check(name, False, f'the metadata of a topic: {named!r}')
        for sent in (b'\0\0\0\2\0\3', b'\0\0\0\0', b'\xff\xff\xff\xff', b'\0\0\0\x0e' + struct.pack('>hhih', 3, 0, 7, 0) + b'\0\0\0\5',
                     # a fetch, and a request to join, in versions the door does not speak
                     b'\0\0\0\x0a' + struct.pack('>hhih', 1, 9, 7, 0), b'\0\0\0\x0a' + struct.pack('>hhih', 11, 9, 7, 0)):
            raw(port, sent, timeout=3)
            if kafka_ask(s, 18, 0, b'') is None:
                return check(name, False, f'{sent!r} ended the door: {door.poll()}')
        astray_name = kafka_ask(s, 3, 0, struct.pack('>i', 1) + b'\0\5../up')
        check(name, astray_name is not None and struct.pack('>h', 17) in astray_name and not os.path.exists(os.path.join(d, 'up')), f'a topic whose name is a path: {astray_name!r}')
    finally:
        stop(door)
        shutil.rmtree(d, ignore_errors=True)


class Fields:
    """An answer of the Kafka protocol, read field by field."""

    def __init__(self, data):
        self.data, self.at = data, 0

    def number(self, size):
        self.at += size
        return int.from_bytes(self.data[self.at - size:self.at], 'big', signed=True)

    def held(self, size):
        n = max(self.number(size), 0)
        self.at += n
        return self.data[self.at - n:self.at]

    def text(self):
        return self.held(2).decode()


def kafka_text(said):
    return struct.pack('>h', len(said)) + said.encode()


def kafka_bytes(data):
    return struct.pack('>i', len(data)) + data


def kafka_message(value):
    said = b'\1\0' + struct.pack('>qi', 1700000000000, -1) + kafka_bytes(value)
    said = struct.pack('>I', zlib.crc32(said)) + said
    return struct.pack('>qi', 0, len(said)) + said


class Member(threading.Thread):
    """A consumer of a group, which takes the door's answers as the clients
    of Kafka do: told that a rebalance is on (27) it joins again under its
    id, told that it or its generation is not known (25, 22) it throws the
    id away and joins as another. It reads the topics it is assigned and
    commits where it stands; `ends` says when and how it goes: `leaves`, or
    `killed`, its connection closed and no word said."""

    def __init__(self, test, name, after, ends=None):
        super().__init__(daemon=True)
        self.test, self.called, self.after, self.ends = test, name, after, ends

    def ask(self, api, version, body):
        said = kafka_ask(self.s, api, version, body)
        if said is None:
            raise OSError('the door closed the connection')
        return Fields(said)

    def run(self):
        time.sleep(self.after)
        self.s = socket.create_connection(('127.0.0.1', self.test['port']), timeout=60)
        self.id = ''
        self.until = time.time() + self.ends[1] if self.ends else None
        try:
            while not self.test['over'].is_set():
                part = self.joined()
                if part is not None and not self.reads(part):
                    break
            if self.ends is None or self.ends[0] == 'leaves':
                self.ask(13, 0, kafka_text('g') + kafka_text(self.id))
        except (OSError, struct.error) as why:
            self.test['wrong'].append(f'{self.called}: {why!r}')
        self.s.close()

    def joined(self):
        """The topics it is assigned, none where it is to join again."""
        topics = self.test['topics']
        meta = struct.pack('>hi', 0, len(topics)) + b''.join(kafka_text(t) for t in topics) + kafka_bytes(b'')
        said = self.ask(11, 1, kafka_text('g') + struct.pack('>ii', SESSION * 1000, 60000) + kafka_text(self.id) + kafka_text('consumer') + struct.pack('>i', 1) + kafka_text('roundrobin') + kafka_bytes(meta))
        err, self.generation = said.number(2), said.number(4)
        said.text()
        leader, self.id = said.text(), said.text()
        members = sorted((said.text(), said.held(4))[0] for _ in range(said.number(4)))
        if err:
            self.id = ''
            return None
        gives = b''
        if leader == self.id:
            # (a leader takes a moment to share the topics out, and others
            # join in it)
            time.sleep(0.05)
            for i, m in enumerate(members):
                given = [t for j, t in enumerate(topics) if j % len(members) == i]
                gives += kafka_text(m) + kafka_bytes(struct.pack('>hi', 0, len(given)) + b''.join(kafka_text(t) + struct.pack('>ii', 1, 0) for t in given) + kafka_bytes(b''))
        said = self.ask(14, 0, kafka_text('g') + struct.pack('>i', self.generation) + kafka_text(self.id) + struct.pack('>i', len(members) if gives else 0) + gives)
        err = said.number(2)
        if err:
            if err in (22, 25):
                self.id = ''
            time.sleep(0.1)
            return None
        part = Fields(said.held(4))
        part.number(2)
        return [(part.text(), [part.number(4) for _ in range(part.number(4))])[0] for _ in range(part.number(4))]

    def reads(self, topics):
        """Reads its topics until a rebalance; whether it is to go on."""
        places = {}
        if topics:
            said = self.ask(9, 1, kafka_text('g') + struct.pack('>i', len(topics)) + b''.join(kafka_text(t) + struct.pack('>ii', 1, 0) for t in topics))
            for _ in range(said.number(4)):
                t = said.text()
                for _ in range(said.number(4)):
                    said.number(4)
                    places[t] = max(said.number(8), 0)
                    said.text()
                    said.number(2)
        began = time.time()
        turns = [[t, self.called, began, began] for t in topics]
        with self.test['lock']:
            self.test['turns'] += turns
        beat = began
        while not self.test['over'].is_set():
            if self.until and time.time() > self.until:
                return False
            if topics:
                said = self.ask(1, 0, struct.pack('>iiii', -1, 50, 1, len(topics)) + b''.join(kafka_text(t) + struct.pack('>iiqi', 1, 0, places[t], 100000) for t in topics))
                came = False
                for _ in range(said.number(4)):
                    t = said.text()
                    for _ in range(said.number(4)):
                        said.number(4), said.number(2), said.number(8)
                        rows = Fields(said.held(4))
                        while rows.at < len(rows.data):
                            place = rows.number(8)
                            message = Fields(rows.held(4))
                            message.at = 14
                            message.held(4)
                            with self.test['lock']:
                                self.test['seen'].add((t, place, message.held(4)))
                            places[t], came = place + 1, True
                if came:
                    self.ask(8, 2, kafka_text('g') + struct.pack('>i', self.generation) + kafka_text(self.id) + struct.pack('>qi', -1, len(topics)) + b''.join(kafka_text(t) + struct.pack('>iiq', 1, 0, places[t]) + kafka_text('') for t in topics))
            else:
                time.sleep(0.05)
            for turn in turns:
                turn[3] = time.time()
            if time.time() - beat > 0.3:
                beat = time.time()
                err = self.ask(12, 0, kafka_text('g') + struct.pack('>i', self.generation) + kafka_text(self.id)).number(2)
                if err in (22, 25):
                    self.id = ''
                if err:
                    return True
        return True


SESSION = 6  # seconds a member may be silent


def kafka_group(interpreted):
    """A consumer group whose members start together, come later, leave and
    are killed: each message is read, no topic by two members at once, and
    the first is not waited for until a session is over (each member that
    was told its generation is not known had joined as another, and the one
    it had been was waited for: a group had stopped reading for good)."""
    name = f'a group of consumers that come and go reads every message ({mode(interpreted)})'
    d = fresh('kafka-group')
    port = free_port()
    write(d, 'door.co', KAFKA.replace('{port}', str(port)))
    door = start(d, interpreted, 'door.co')
    test = {'port': port, 'topics': ['t0', 't1', 't2', 't3'], 'over': threading.Event(), 'lock': threading.Lock(), 'seen': set(), 'turns': [], 'wrong': []}
    try:
        if not wait_for(port, 60 if interpreted else 600, door):
            return check(name, False, unheard(door, port))
        s = socket.create_connection(('127.0.0.1', port), timeout=60)
        made = set()

        def produced(t, value):
            said = Fields(kafka_ask(s, 0, 0, struct.pack('>hii', 1, 10000, 1) + kafka_text(t) + struct.pack('>ii', 1, 0) + kafka_bytes(kafka_message(value))))
            said.number(4), said.text(), said.number(4), said.number(4), said.number(2)
            made.add((t, said.number(8), value))
        for t in test['topics']:
            produced(t, b'the first')
        began = time.time()
        members = [Member(test, 'the first', 0), Member(test, 'the second', 0.005, ('leaves', 3)), Member(test, 'the third', 0.01, ('killed', 4)), Member(test, 'the fourth', 1.5)]
        for m in members:
            m.start()
        n = 0
        while time.time() - began < 6:
            produced(test['topics'][n % 4], b'%d' % n)
            n += 1
            time.sleep(0.03)
        end = time.time() + 4 * SESSION
        while time.time() < end and not made <= test['seen']:
            time.sleep(0.1)
        test['over'].set()
        for m in members:
            m.join(60)
        turns = sorted(test['turns'], key=lambda turn: turn[2])
        first = [min([turn[2] for turn in turns if turn[0] == t] or [end]) - began for t in test['topics']]
        both = [(a, b) for i, a in enumerate(turns) for b in turns[i + 1:] if a[0] == b[0] and a[1] != b[1] and b[2] < a[3]]
        check(name, made <= test['seen'] and test['seen'] <= made and not both and max(first) < SESSION and not test['wrong'],
              f'{len(made)} written, {len(made - test["seen"])} of them not read, {len(test["seen"] - made)} read that are not theirs, the first readers after {max(first):.1f} s, two at once: {both[:2]}, {test["wrong"][:3]}, the door {door.poll()}')
    finally:
        test['over'].set()
        stop(door)
        shutil.rmtree(d, ignore_errors=True)


def python_with_kafka():
    for p in [os.environ.get('CROW_KAFKA_PYTHON'), sys.executable, 'python3']:
        if p and subprocess.run([p, '-c', 'import kafka'], capture_output=True).returncode == 0:
            return p
    return None


def kafka_door(python, interpreted, script):
    name = f'the pure-Python client through the {mode(interpreted)} door ({script})'
    d = fresh('kafka')
    port = free_port()
    write(d, 'door.co', KAFKA.replace('{port}', str(port)))
    door = start(d, interpreted, 'door.co')
    try:
        if not wait_for(port, 60 if interpreted else 600, door):
            return check(name, False, unheard(door, port))
        p = subprocess.run([python, os.path.join(HERE, 'doors', script), f'127.0.0.1:{port}'], capture_output=True, text=True)
        check(name, p.returncode == 0 and 'OK' in p.stdout, f'{p.stdout[-600:]}\n{p.stderr[-600:]}')
    finally:
        stop(door)
        shutil.rmtree(d, ignore_errors=True)


def main():
    global built
    print(f'doors: Magpie driven from outside, both modes ({CROW})\n')
    start_at = time.time()
    built = tempfile.mkdtemp(prefix='magpie-built-')
    try:
        checks()
    finally:
        shutil.rmtree(built, ignore_errors=True)
    took = time.time() - start_at
    if failures:
        print(f'\n✗ {len(failures)} failed ({took:.1f}s)')
        sys.exit(1)
    print(f'\n✓ the doors answer alike in both modes ({took:.1f}s)')


def checks():
    for interpreted in (True, False):
        http_door(interpreted)
        shared(interpreted)
        astray(interpreted)
        cut_follow(interpreted)
        damaged_follow(interpreted)
        folded_follow(interpreted)
        redis_door(interpreted)
        kafka_wire(interpreted)
        kafka_group(interpreted)
        counted(interpreted)
        beside(interpreted)
        folded(interpreted)
        refused(interpreted)
        placed(interpreted)
        cut_claim(interpreted)
    threads_beside()
    killed_door()
    cut_put(True)
    cut_put(False)
    for interpreted, step in ((True, 'placed'), (True, 'listed'), (False, 'placed'), (False, 'listed')):
        cut_merge(interpreted, step)
    python = python_with_kafka()
    if python is None:
        print('  skip  the Kafka door: no Python with kafka-python (set CROW_KAFKA_PYTHON)')
    else:
        for script in ('kafka_driver.py', 'kafka_driver2.py'):
            for interpreted in (True, False):
                kafka_door(python, interpreted, script)


if __name__ == '__main__':
    main()
