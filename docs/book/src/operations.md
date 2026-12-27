# Operations: the figures, a backup, a restore

```crow
use magpie
use frame

gone = rm['ex_ops']
gone = rm['ex_ops_copy']
made = mkdir['ex_ops']
a = magpie.batch['ex_ops', frame.new[id = [1, 2], qty = [10, 20]], by = ['id']]
b = magpie.batch['ex_ops', frame.new[id = [2, 3], qty = [25, 30]], by = ['id']]
figures = magpie.metrics['ex_ops']
log[figures.files]
log[figures.rows]
log[figures.head]
log[figures.bytes[0] gt 0]
log[magpie.backup['ex_ops', 'ex_ops_copy']]
gone = rm['ex_ops']
log[magpie.restore['ex_ops_copy', 'ex_ops']]
log[magpie.latest['ex_ops'].qty]
gone = rm['ex_ops']
gone = rm['ex_ops_copy']
```

```text
[2]
[4]
[3]
true
3
3
[10, 25, 30]
```

`metrics` is the log's figures as a frame of one row, a table a program
keeps by writing it to a log of its own. `backup` copies the live files
and the manifest under a directory or an `s3://` prefix and writes a
`listing` last, so a backup is whole only when its listing is; `restore` copies them back,
and the batches written since are the rest of the log. A backup into a
place that holds an older one copies the files that are new, and its
listing says `unfinished` while files of the old one are replaced;
`restore` refuses such a listing, and refuses a directory that holds
batches or segments the backup does not, since the log there would be
neither the one nor the other.

## When a log is merged, and what that takes

A log is merged when a program asks for it, and never by itself: no write
merges it, and none of the servers does (the Kafka server folds only the
two logs it keeps for its groups). A program calls `merge` when it suits
it, after a load or once an hour, or a client of the HTTP server asks for
one (`curl -X POST 'http://host:9000/orders/merge'`). A log that is never
merged loses nothing by it but time: each flush leaves a file, and a read
looks through them all.

`merge` folds the batch files into a segment sorted by the log's keys,
and eight segments of a level into one of the next. Of a log with keys it
keeps the newest row of each and drops the ones before it;
`merge[dir, every = true]` (`/orders/merge?every=true`) keeps them all,
for a log whose history is read, by `prior` or by `since`.

It holds a row group of each file it folds and the segment it writes, not
the log: a large load is folded in portions of 64 MB of rows, a segment
each, and a segment ends at a gigabyte. Readers see the files as they
were until the last of them is written, then the segments. Reckon with 0.7 GB of memory
after a load of millions of rows, and two to four times a segment's size
where a level folds into a large one.

## A manifest that is missing

A log's `manifest` file names its keys, its merged segments and its time
column. Where it is missing, every verb says so, rather than read the
files as a log without keys. Bring it back from a backup. Where there is
none and the log was never merged, declare the log anew by the keys that
the refusal names:

```crow
use magpie
use magpie.manifest
use frame

gone = rm['ex_lost']
made = mkdir['ex_lost']
a = magpie.batch['ex_lost', frame.new[id = [1, 2], qty = [10, 20]], by = ['id']]
b = magpie.batch['ex_lost', frame.new[id = [2, 3], qty = [25, 30]], by = ['id']]
gone = rm['ex_lost/manifest']
log[magpie.latest['ex_lost'].reason]
m = manifest.declare['ex_lost', ['id'], [], []]
log[magpie.latest['ex_lost'].qty]
gone = rm['ex_lost']
```

```text
magpie: the manifest of 'ex_lost' is missing: its files are keyed by id
[10, 25, 30]
```
