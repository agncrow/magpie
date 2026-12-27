# The Kafka protocol: `use magpie.kafka`

```crow
use magpie.kafka
use frame

gone = rm['ex_kafka']
served = kafka.serve['ex_kafka', 0, rounds = 3]
log[served]
log[exists['ex_kafka']]
gone = rm['ex_kafka']
```

```text
0
true
```

`kafka.serve[root, port]` is the door: a Kafka client that connects to the port
is spoken to in the protocol a 0.10.1 broker speaks, its records landing
in the magpie's logs under the root, one log per topic, so a topic's
name is one directory's name, and none of the doors' own logs (`_groups`,
`_offsets`, `_kv`). A fetch answers within the bytes the client asks for,
a consumer may ask for the offset of a moment, and a member of a group
that is not heard from for its session's time leaves it. When a member
comes or goes, the group's topics are shared out again once every member
has joined again, as at a broker, so no topic has two readers. The block above
runs the door's loop three rounds with nobody connecting; a producer and a
consumer group driven against a running door are tests/doors.py's, with
the pure-Python client.
