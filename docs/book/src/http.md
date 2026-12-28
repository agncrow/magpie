# HTTP: the verbs from another process

```crow
use magpie
use frame

gone = rm['ex_door']
made = mkdir['ex_door']
a = magpie.batch['ex_door/orders', frame.new[id = [1, 2], qty = [10, 20]], by = ['id']]
served = magpie.door['ex_door', 0, rounds = 3]
log[served]
gone = rm['ex_door']
```

```text
0
```

`door[root, port]` serves every log under the root over HTTP: a
request's path names the log and the verb (`/orders/latest`,
`/orders/lookup`, `/orders/search`, `/orders/summary`, …), the query its
arguments, the body the rows of a `/orders/put` or `/orders/batch` as
JSON records, and the answer a frame as JSON records. An answer of no
rows is an empty list. Where the request says `empty=columns`, as the
verbs given a URL do, it is one row made up to show the columns
(`{"columns":[{"id":0,"note":""}]}`), and the frame a program reads has
the columns it would have with rows. A program in
another process reaches a log through the same verbs given its URL —
`latest['http://host:9000/orders']`, `batch['http://host:9000/orders',
rows]` — and so does any HTTP client
(`curl 'http://host:9000/orders/lookup?on=id&equal=2'`). A log's name
with a space or an accent is written as a URL writes one
(`/my%20log/latest`). A verb's
options go by URL as they go by name (`merge?every=true`,
`batch?by=id&stem=true`), a list as values with commas between them, or,
where a value holds a comma, as a JSON list under the name and `_json`
(`lookup?on=name&equal_json=["red, green"]`). The door merges a log only
when it is asked to (`curl -X POST 'http://host:9000/orders/merge'`).

A refusal is `{"error": …}` with status 400 — a count that is no whole
number (`from=abc`) and a parameter the verb does not take (`sen=5` for
`seen=5`) among them — and what is no request at all is refused with a
status of its own and its connection closed, the door going on for the
others.

JSON has no word for a moment, and none for what kind a column without a
value is of; it writes 10.0 as 10. So the rows of a request are read as
the log holds them: a text in a column of moments is the moment it
writes in ISO 8601, a 10 in a column of floats is a float. A moment
asked for (`on=at&equal=2026-01-01T09:30:00Z`) is written so too, or as
its milliseconds. A first
batch, whose log holds nothing yet, may name its kinds:

```
curl -d '[{"id": 1, "at": "2026-01-01T09:30", "px": 10, "note": null}]' \
  'http://host:9000/ticks/batch?by=id&time=at&kinds=px:float,note:text'
```

(the `time` column's texts are moments without being named). The labels
of a `/ticks/prior` are read the same way, their keys and their times as
the log's. A value that is none of its column's kind is refused, naming
both. The verbs given a URL say the kinds themselves, so a frame sent
over HTTP is the frame a directory would hold.

Lists of numbers, all of one length, make a column of vectors. Any other
list, and an object, is kept as text, the JSON it is (`{"a": 1}` as
`{"a":1}`), and so is each value of a column whose values are of several
kinds.

The block above runs the door's loop three rounds with
nobody connecting; a client's session in both modes is tests/doors.py.
