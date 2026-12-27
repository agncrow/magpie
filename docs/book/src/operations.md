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
