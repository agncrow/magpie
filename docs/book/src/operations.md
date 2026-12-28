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
merged loses nothing by it but time: each flush leaves a file, and a
search, an aggregate or a read by key looks through them all (a read of
the newest rows opens the newest files alone).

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

## Files that are damaged

A disk can fail without saying so, and a copy can be cut short. Each part
of a file Magpie writes has a checksum, and `verify` reads all of a log's
files and holds them to theirs:

```crow
use magpie
use frame
use sys

gone = rm['ex_damage']
gone = rm['ex_damage_copy']
made = mkdir['ex_damage']
a = magpie.batch['ex_damage', frame.new[id = [1, 2], qty = [10, 20]], by = ['id']]
b = magpie.batch['ex_damage', frame.new[id = [2, 3], qty = [25, 30]], by = ['id']]
log[magpie.verify['ex_damage'].files]
log[magpie.backup['ex_damage', 'ex_damage_copy']]

--- a byte of the second file changes on the disk
path = 'ex_damage/000000000001.batch'
data = file[path]
kept = store[path, set[data, 20, 255]]
log[magpie.verify['ex_damage'].reason]
log[magpie.backup['ex_damage', 'ex_damage_copy'].ok]

--- the backup still holds the good one
log[magpie.restore['ex_damage_copy', 'ex_damage']]
log[magpie.verify['ex_damage'].files]
gone = rm['ex_damage']
gone = rm['ex_damage_copy']
```

```text
[2]
3
the log at 'ex_damage' is not as it was written: 'ex_damage/000000000001.batch' is damaged: its 24 bytes at 8 do not match their checksum
false
3
[2]
```

`merge`, `backup`, `restore` and `follow` check every file they read in
the same way and stop at a damaged one, naming it, with nothing changed:
a backup never replaces the good copy of a file with a damaged one. A
read such as `latest` or `lookup` checks less, for its speed: the footer
and the index of a file, and not its cells. So check a log that matters
now and then, or back it up, which checks it. Over HTTP it is
`curl 'http://host:9000/orders/verify'`; the server answers nobody else
while it reads.

A file is written once and never changed, so a damaged one is mended by
the same file from elsewhere: from the last backup, or from a follower's
directory. On a follower, remove the file and `follow` again.

Where no copy is left, the damaged part's rows are lost. The others can be
carried into a new log, one group of a file (65,536 rows at the most) at a
time. Leave the damaged file where it is until then: a log is not read
without a segment its manifest names.

```crow
use magpie
use magpie.fileformat
use frame
use sys

gone = rm['ex_hurt']
gone = rm['ex_carried']
made = mkdir['ex_hurt']
a = magpie.batch['ex_hurt', frame.new[id = [1, 2], qty = [10, 20]], by = ['id']]
b = magpie.batch['ex_hurt', frame.new[id = [2, 3], qty = [25, 30]], by = ['id']]
data = file['ex_hurt/000000000001.batch']
kept = store['ex_hurt/000000000001.batch', set[data, 20, 255]]

for path in magpie.batches['ex_hurt'].path
    held = fileformat.opened[path, strict = true]
    if not held.ok
        log[held.reason]
    else
        cols = fileformat.wanted[held, ['id', 'qty']]
        for g in range[len[held.footer.groups]]
            rows = fileformat.group_of[held, g, cols]
            if rows.ok
                at = magpie.batch['ex_carried', rows, by = ['id']]
            else
                log[rows.reason]
log[magpie.latest['ex_carried'].qty]
gone = rm['ex_hurt']
gone = rm['ex_carried']
```

```text
magpie: 'ex_hurt/000000000001.batch' is damaged: its 24 bytes at 8 do not match their checksum
[10, 20]
```

A log written by Magpie v0.1.4 or before has files without checksums
(`verify` counts those that have them as `summed`). They are read as they
always were, and `verify` can tell of them only that they cannot be read.
A `merge` folds the log's batches into a segment that has checksums, and an
older segment when its level is folded into the next. `backup` compares a
file without checksums with the copy an older backup holds, and stops where
they differ: one of the two is damaged, and nothing says which.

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
