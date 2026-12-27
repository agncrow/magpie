#!/usr/bin/env python3
"""Magpie from outside, in both modes: the HTTP door (`magpie.door`)
reached by a plain client and by a second program through the verbs given
the door's URL; a log shared by a leader (`magpie.share`) and followed by
followers, and a server that lists files out of the log's directory; four
processes that write one log at once; a merge and a put ended at a cut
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


def wait_for(port, secs):
    end = time.time() + secs
    while time.time() < end:
        try:
            socket.create_connection(('127.0.0.1', port), timeout=1).close()
            return True
        except OSError:
            time.sleep(0.1)
    return False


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
    except ProcessLookupError:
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
CLIENT = "use magpie\nuse frame\n\nd = 'http://127.0.0.1:{port}/orders'\nlog[magpie.head[d]]\nlog[magpie.batch[d, frame.new[id = [3], qty = [30]]]]\nlog[magpie.latest[d].qty]\nlog[magpie.lookup[d, ['id'], ['2'], ['qty']].qty]\nlog[magpie.latest[d, equal = ['3']].qty]\nlog[magpie.summary[d, [], ['qty'], ['sum']].qty_sum]\nlog[magpie.since[d, 1, 2].qty]\nlog[magpie.put[d, frame.new[id = [4], qty = [40]]]]\nlog[magpie.sync[d] gte 1]\nlog[len[magpie.merge[d]] gt 0]\nlog[magpie.batches[d].form]\nlog[magpie.lookup[d, ['nosuch'], ['1']].kind]\ne = 'http://127.0.0.1:{port}/notes'\nlog[magpie.batch[e, frame.new[id = [1, 2], note = ['red, green', 'the tables']], by = ['id'], stem = true]]\nlog[magpie.batch[e, frame.new[id = [1], note = ['blue']]]]\nlog[len[magpie.merge[e, every = true]] gt 0]\nlog[len[magpie.scan[e]]]\nlog[magpie.lookup[e, ['note'], ['red, green']].id]\nlog[magpie.search[e, 'note', ['red, green']].id]\nlog[magpie.search[e, 'note', ['table']].id]\nfor none in [magpie.latest[e, equal = ['9']], magpie.lookup[e, ['note'], ['no such']], magpie.since[e, 90], magpie.search[e, 'note', ['nowhere']]]\n    log['`len[none]` `none.columns`']\n"


def http_door(interpreted):
    name = f'the verbs reach the {mode(interpreted)} door over HTTP'
    d = fresh('door')
    port = free_port()
    write(d, 'door.co', DOOR.replace('{port}', str(port)))
    door = start(d, interpreted, 'door.co')
    try:
        if not wait_for(port, 60 if interpreted else 600):
            return check(name, False, f'the door did not listen on {port}')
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
        # a second program, through the verbs given the URL, in the other mode
        write(d, 'client.co', CLIENT.replace('{port}', str(port)))
        code, out, err = run(d, not interpreted, 'client.co')
        want = "1\n2\n[10, 20, 30]\n[20]\n[30]\n[60]\n[20, 30]\n3\ntrue\ntrue\n['segment']\nmagpie\n0\n2\ntrue\n3\n[1]\n[1]\n[2]\n0 ['_pos', 'id', 'note']\n0 ['_pos', 'id', 'note']\n0 []\n0 ['_pos', 'id', 'note', 'score']\n"
        check(name, out == want, f'the client printed {out!r}, wanted {want!r}: {err[-400:]}')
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
        if not wait_for(port, 60 if leader_interpreted else 600):
            return check(f'a log shared by the {mode(leader_interpreted)} leader', False, f'the leader did not listen on {port}')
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
        write(d, 'after.co', AFTER_CRASH)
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
        began = time.time()
        code, out, err = run(d, True, 'after.co')
        took = time.time() - began
        want = "['batch', 'batch', 'batch']\n[25, 30, 15]\n4\ntrue\n['segment']\n[25, 30, 15]\n[25]\n5\n"
        if code != 0 or out != want:
            return check(name, False, f'after the cut: {code} {out!r}, wanted {want!r}: {err[-400:]}')
        left = files_in(d, '.part')
        check(name, not any(n.startswith('.changing.') for n in left) and took < 40 and len(files_in(d, '.segment', '.batch')) == 2, f'the claims gone, and one segment and the batch written after: {left} {files_in(d, ".segment", ".batch")}, {took:.0f} s')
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
        if not wait_for(port, 60 if interpreted else 600):
            return check(name, False, f'the door did not listen on {port}')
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
        if not wait_for(port, 60 if interpreted else 600):
            return check(name, False, f'the door did not listen on {port}')
        s = socket.create_connection(('127.0.0.1', port), timeout=30)
        named = kafka_ask(s, 3, 0, struct.pack('>i', 1) + b'\0\3one')
        if named is None or b'\0\3one' not in named:
            return check(name, False, f'the metadata of a topic: {named!r}')
        for sent in (b'\0\0\0\2\0\3', b'\0\0\0\0', b'\xff\xff\xff\xff', b'\0\0\0\x0e' + struct.pack('>hhih', 3, 0, 7, 0) + b'\0\0\0\5'):
            raw(port, sent, timeout=3)
            if kafka_ask(s, 18, 0, b'') is None:
                return check(name, False, f'{sent!r} ended the door: {door.poll()}')
        astray_name = kafka_ask(s, 3, 0, struct.pack('>i', 1) + b'\0\5../up')
        check(name, astray_name is not None and struct.pack('>h', 17) in astray_name and not os.path.exists(os.path.join(d, 'up')), f'a topic whose name is a path: {astray_name!r}')
    finally:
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
        if not wait_for(port, 60 if interpreted else 600):
            return check(name, False, f'the door did not listen on {port}')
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
        redis_door(interpreted)
        kafka_wire(interpreted)
        counted(interpreted)
        folded(interpreted)
        cut_claim(interpreted)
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
