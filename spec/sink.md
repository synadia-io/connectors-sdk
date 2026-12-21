# Sink — cross-connector contract

Language-neutral contract for a sink: a connector that reads messages
from NATS and writes them to an external system (`class: sink` in
`manifest.md`). It says how often a sink pulls, when it acks a message,
what it does when a write fails, what a park holds, and what `skip`
means for a message.

A sink reads either a durable JetStream pull consumer, called the
durable below, or a core NATS subscription. The rules are written for
the durable; "Core NATS" says how they change without one. Related:
`credentials.md` (a sink's grants), `lifecycle.md` (park, D-15, and
drain, D-16), `admin.md` (`resume` and `skip`), `status.md` (the sink's
cursor, D-7).

## Pulling

From its first pull request on, a running sink that holds no message
doesn't leave the durable without a pull request for longer than one
second. It keeps a request waiting there, a long poll, or sends short
ones at least that often.

A sink stops pulling while it holds a batch whose write failed (D-18),
while it is parked ("Park") and when it drains ("Drain"). The bound is
what tells such a sink from one that is only between two pulls: a sink
that still pulled would have sent a request within the second.

A pull request that fails, as during an outage of NATS, is outside the
bound. The sink may retry it with a backoff longer than one second.

## Ack after the write (D-17)

A sink acks a message only after the external system has durably
acknowledged the write the message causes. An ack sent any earlier
loses the message if the write then fails or the process dies first,
because the server does not deliver an acked message again.

The opposite failure can't be ruled out. A write can succeed and its ack
still be lost, because the process dies between the two or the ack never
reaches the server. The server then delivers the message again and the
sink writes it a second time. A sink's writes must therefore be safe to
repeat, as `credentials.md` already asks of every connector.

A message that causes no write, such as one a transform drops, is acked
once the sink has decided that it causes none.

The durable acks explicitly. A sink refuses a durable with any other
ack policy: under `AckAll`, the ack of one message acks every earlier
one, written or not, and a crash then loses those.

## Hold and retry (D-18)

A sink keeps a batch whose write failed transiently and retries it in
process. While it holds that batch, it neither naks it nor pulls more
messages. Stream order therefore holds between batches through an
outage of the external system: no message of a later batch is written
while an earlier batch is held. No delivery is spent against the
durable's `MaxDeliver` either, since nothing is redelivered. The sink
decides which failures are transient.

Within a batch, order is the sink's to keep. A sink whose writes
depend on order counts a message as written only once every earlier
message of its batch is, and retries from the first message that
failed, so a later message never lands before an earlier one. A sink
whose writes don't depend on order, such as one that keeps the newest
version by a timestamp the message carries, may write a batch in any
order.

A nak with a delay would hand the batch back for redelivery after that
delay and let the sink pull the next one. A later batch on its first
attempt could then be written before an earlier one on its third, so a
write that replaces a record by key could put an older version over a
newer one. A nak without a delay redelivers at once, so the sink would
spend a delivery on every attempt. Either way, every redelivery counts
against `MaxDeliver`.

**Progress.** A sink sends `InProgress` (the `+WPI` ack) for every
message it holds, from the moment it receives the message until it acks
or terminates it. That covers the write, each retry, and a park. The
interval is a third of the shorter of the durable's `AckWait` and its
smallest `BackOff` entry. The server redelivers a message whose ack
deadline passes. That deadline is `AckWait`, or, on a durable with
`BackOff`, the `BackOff` entry for the message's delivery count, so the
shorter of the two is the tightest deadline a held message can have. At
a third of it, one late or lost `InProgress` doesn't let the deadline
pass. `InProgress` resets the deadline and doesn't count as a delivery.
If the connection to the server is down for longer than the deadline,
the deadline passes anyway, and the server queues the message for the
durable's next pull. The sink's ack, once it can send it, still clears
the message. If another reader of the durable is handed the copy first,
the repeatable writes of D-17 absorb it.

**The budget.** A sink bounds its retries with a retry budget it sets.
If the batch is still failing when the budget is spent, the sink parks
(below). A message the external system will never accept, a poison
message, parks the sink at once without spending the budget.

## Park

A sink parks as every connector does (`lifecycle.md`, D-15). A parked
sink on a durable:

- stops pulling. Messages behind its batch stay in the stream,
  counted in the durable's `num_pending` (`status.md`, D-7);
- holds the message that parked it, and the rest of that batch not yet
  written, and keeps sending `InProgress` for them (D-18). The server
  therefore doesn't redeliver them while the sink still owns them. The
  messages of the batch already written have been acked, unless acks
  are what failed (below);
- waits for `resume` or `skip` (D-19).

**If the process dies while parked,** nothing sends `InProgress` for the
held messages any more. Once their ack deadline passes, the server
redelivers them to whichever instance next reads the durable. That
instance writes them again or parks on them again.

**The `MaxDeliver` caveat.** Holding spends no deliveries, but every
redelivery does, whether after a crash, a drain or a missed deadline.
On a durable with a finite `MaxDeliver`, a held message the server has
already delivered `MaxDeliver` times is not redelivered when its
deadline passes. The server stops tracking it as pending and publishes
a max-deliveries advisory
(`$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<durable>`). The
durable never delivers that message again, so no later reader of the
durable writes it.
This contract can't promise otherwise. A durable with an unlimited
`MaxDeliver`, the server's default, is not exposed to this.

## Park reasons and the skip key (D-19)

A sink that parks on a message gives the reason `<code> seq=<n>`:

- `<code>` names the cause using error codes alone. It is one or more
  codes joined by `/` when a later one qualifies an earlier one. Each
  code is lowercase ASCII letters, digits and `-`. Examples:
  `write-rejected`, or `retry-budget-spent/timeout` for a spent budget
  whose last error was a timeout. The codes are the sink's own
  vocabulary (`lifecycle.md`).
- `<n>` names the message: on a durable, its stream sequence in
  decimal. For poison, it is the first poison message in stream order.
  For a spent budget, it is the first held message, in stream order,
  whose write still fails.

A reason a sink gives is built from codes, never from data. It never
quotes a message's payload, headers or subject, nor an error's text,
which often quotes them. A reason reaches everyone who can read the
status subject and the ops stream that retains it (`status.md`), who
need not be allowed to read the data. That is also why a sink labels
every park it intends: an error it leaves unlabelled is reported as
`runtime-error: <message>` (`lifecycle.md`), and that message is the
error's text.

A park that concerns no single message gives `<code>` alone, with no
`seq=`. One because the durable was deleted holds nothing. One because
acks keep failing holds the messages already written but not yet
acked, and the sink keeps sending `InProgress` for them (D-18).

**`resume`** first acks the held messages already written, then
retries the writes of the rest, in stream order, with a fresh retry
budget, and the sink pulls again once that is done. The message that
parked the sink is retried with the rest, so a poison message parks it
again. `skip` is the way past one.

**`skip`.** On a durable, the key (`admin.md`) is the `seq=` of the
current park reason, in decimal. `skip` terminates that message (the
`+TERM` ack), so the durable never delivers it again. Then it behaves
like `resume` for the rest of what the sink holds. Any other key is an
error, as is any `skip` while the reason has no `seq=`, and the sink
stays parked. `skip` stays optional for a sink, as for every connector
(`contract.md`); a sink that offers it follows this section.

## Core NATS

A sink on a core NATS subscription has no durable. Core NATS has no
acks and no redelivery, so delivery is at most once:

- A sink holds and retries a failed batch in process, as on a durable
  (D-18). There is nothing to ack, so D-17's ack timing and `InProgress`
  don't apply. D-17's repeatable writes still do, since a retry repeats
  whatever part of the batch already landed.
- A message the sink holds when its process dies is lost.
- Messages that arrive while the sink retries are kept only as far as
  its NATS client buffers them. A client drops what overflows its
  buffer.
- Messages that arrive while the sink is parked may be lost, and a
  sink can't count on any of them: core NATS keeps nothing for a
  subscriber that isn't reading.
- Core messages carry no sequence, so the sink counts the messages it
  receives, and `seq=` names the held message by that counter, in
  decimal. The counter starts over with the process, since nothing it
  numbers outlives the process. The skip key is the current reason's
  `seq=`. `skip` drops that message, which is never written, and then
  behaves like `resume`. `resume` retries what is held.

## Drain

On `SIGTERM` (`lifecycle.md`, D-16), a sink stops pulling and starts no
new write, including a retry. It lets the write in flight finish, acks
what was written, and leaves the rest unacked, for the server to
redeliver once their ack deadline passes. All of this fits within
D-16's 10 seconds. A write that hasn't finished when the sink has to
stop is abandoned unacked, and its messages are redelivered as well
(D-17). A parked sink has no write in flight and leaves everything it
holds to redeliver. Over core NATS nothing is redelivered, so whatever
wasn't written by the time the drain ends is lost.

## Status

A sink on a durable reports the durable's `num_pending` and
`ack_pending` in its status cursor, whether parked or not, and
`num_pending` is its canonical lag number (`status.md`, D-7). A sink on
core NATS reports a null cursor. Example: `examples/status.sink.json`,
a sink parked on the message at stream sequence 1042.

## Known gap: one image, two connectors

A connector that is both a source and a sink is two manifests sharing
an image (`manifest.md`). A manifest whose `spec` is `"embedded"` gets
the spec document the image prints for `spec` with no other arguments
(`contract.md`, D-11). That is the spec of whichever connector the
image runs by default, so any other connector on the same image can't
use an embedded spec: its manifest would get the default's. Such a
connector's manifest names its spec by URI instead. This stays open
until `manifest.md` is amended for images that carry more than one
connector.
