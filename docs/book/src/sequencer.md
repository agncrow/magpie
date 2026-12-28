# The sequencer: put, a key's newest row, and a commit decided in memory

```crow
use magpie
use frame
use math

gone = rm['ex_tail']
made = mkdir['ex_tail']
first = magpie.put['ex_tail', frame.new[id = [1, 2], qty = [10, 20]], by = ['id']]
log[first]
log[int[sum[magpie.batches['ex_tail'].rows]]]
log[magpie.since['ex_tail', 0].qty]
second = magpie.put['ex_tail', frame.new[id = [2, 3], qty = [25, 30]]]
log[magpie.latest['ex_tail', equal = ['2']].qty]
log[len[magpie.latest['ex_tail', equal = ['9']]]]
log[magpie.sync['ex_tail'] gte 1]
log[int[sum[magpie.batches['ex_tail'].rows]]]
stale = magpie.commit['ex_tail', frame.new[id = [2], qty = [26]], seen = 1, columns = ['id'], equal = ['2']]
log[stale.reason]
fine = magpie.commit['ex_tail', frame.new[id = [2], qty = [26]], seen = 3, columns = ['id'], equal = ['2']]
log[fine]
log[magpie.latest['ex_tail', equal = ['2']].qty]
gone = rm['ex_tail']
```

```text
0
2
[10, 20]
[25]
0
true
4
conflict: id = 2 was written at position 2, after snapshot 1
4
[26]
```

Every write of a process goes through the log's sequencer: `put` gives
the rows their positions as they arrive and the process reads them at
once, as the catalog's `pending` row; the flush the put asks for writes
them as a batch file (`later`: at once under `crow run -i`, on a thread
compiled), or `sync` does now, and `batch` is a put
and a flush, durable before it answers, its rows read by nobody until
they are written. A program that comes to its last line waits for the
flush; a compiled one that ends itself with `exit[0]` does not, and calls
`sync` first.

Every read of the process shows a put at once and waits for no disk. The
position of a row that is still pending is not yet its own for good: the
process may be killed before the flush, or a second one's rows be written
first, and then another row stands there. So what goes on from a position
asks for one that stays. `settled` flushes the rows put and answers the
log's last position, and `tail` flushes them and answers the rows past the
position it is given. A consumer begins at `settled` (or at -1, for every
row), goes on with `tail`, the last `_pos` it saw the next call's, and
misses nothing, also where the writing process was killed in between. A
`commit` takes as `seen` the `_pos` of the row that was read, which it
checks, or what `settled` answered before the read.

A counter is read, and written one higher where nobody wrote it in
between; who comes second reads again:

```crow
use magpie
use frame

fn counted[dir, id]
    n = 0
    while true
        row = magpie.latest[dir, equal = [id]]
        n = int[row.n[0]]
        c = magpie.commit[dir, frame.new[id = [id], n = [n + 1]], seen = row._pos[0], columns = ['id'], equal = [id]]
        if c.ok
            return n + 1
        if not starts[c.reason, 'conflict:']
            return c

gone = rm['ex_counter']
made = mkdir['ex_counter']
first = magpie.batch['ex_counter', frame.new[id = ['a', 'b'], n = [0, 7]], by = ['id']]
log[counted['ex_counter', 'a']]
log[counted['ex_counter', 'a']]
log[counted['ex_counter', 'b']]
log[magpie.latest['ex_counter'].n]
gone = rm['ex_counter']
```

```text
1
2
8
[2, 8]
```

A cell read from a log is an int, a float or text only once the program
reads it: `int[row.n[0]]` is the count as an int, where `row.n[0] + 1` is
a float, which a column of ints refuses.

`latest` of one key (`equal`) reads the newest row of a
key from the image the sequencer keeps in memory, and a `commit` whose
reads are the log's keys is decided against the sequencer's index in
memory, in the one step that appends its rows: of two threads that read
one key and commit, one is refused with `conflict:`, reads again and
goes on. The threads of a process may write, commit, merge and read one
log at once. One process writes a log, and any number read it. Where a
second one writes it all the same, neither loses the other's rows: each
has a sequencer of its own, which reads what the other flushed before it
writes, and the rows of a `put` whose place the other took first move to
the positions after it. Two processes may merge a log at once as well:
one at a time changes the manifest, and the merge that finds its files
folded by the other folds what is left. A merge refused all the same
(`… while this one ran`, or `… there is its claim` after a minute and a
half of waiting) has changed nothing: ask it again. One that is killed
half-way blocks nobody, and the next merge removes what it left, so
there is no file to delete by hand.
