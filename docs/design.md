# Design

## Background

A resident Claude CLI session on a desktop machine is useful, but it is tied to
that machine's terminal. The owner is often somewhere else with only a phone.

Slack already solves the "somewhere else with only a phone" half: it has good
mobile clients, it stores messages durably, and a private channel is a natural
place for a one-to-one conversation. What is missing is a way for the local
agent session to read from and write to that channel.

This project is that piece and nothing more. It is an MCP server the CLI loads
like any other tool provider. The agent calls a blocking `slack_wait` in a
loop; the bridge holds the WebSocket, catches up on anything missed, and hands
messages over. Replies go back through `slack_post`.

Concretely, a resident session runs a prompt along the lines of *"call
`slack_wait`; when a message comes back, do what it asks and reply with
`slack_post`; then call `slack_wait` again"*, and the owner gets a working chat
with their own machine.

## Architecture

```
   phone / desktop Slack
            │
            │  private channel #agent
            ▼
     ┌──────────────┐
     │    Slack     │   messages persist here; this is the source of truth
     └──────┬───────┘
            │  Socket Mode WebSocket (live)
            │  conversations.history  (catch-up)
            ▼
 ┌───────────────────────────────┐
 │  slack-bridge-mcp-server      │   this project
 │                               │
 │  bridge/  connection, cursor, │
 │           filtering, merge    │
 │  server/  MCP tool surface    │
 └───────────────┬───────────────┘
                 │  MCP over stdio (JSON-RPC on stdin/stdout)
                 ▼
        ┌──────────────────┐
        │   Claude CLI     │   parent process; owns the session
        │  resident session│
        └──────────────────┘
```

The bridge is a child process of the CLI with exactly the session's lifetime.
There is no daemon, no HTTP listener, no launchd job, and no state shared
between sessions beyond a single cursor file.

## Fixed decisions

### 1. A stdio MCP server, not a service

The bridge runs as a child process of the Claude CLI and speaks MCP over
stdin/stdout. It starts when the session starts and dies when the session dies.

The alternative — a long-lived daemon the session talks to over HTTP — would
need its own lifecycle management, its own port, its own authentication between
the CLI and the daemon, and a story for what happens when two sessions connect
to it. A child process gets all of that for free from the operating system.

The cost is that the Slack connection does not survive between sessions.
Decision 3 makes that cost small.

### 2. Lazy connect

Nothing touches the network at process startup. The Socket Mode connection is
opened by the first tool call that needs Slack — `slack_wait` in a resident
session, but any of the others will do it just as well.

This is what lets the server sit in every project's `.mcp.json` unconditionally.
Most sessions never call `slack_wait`, and those sessions never open a socket,
never authenticate, and never take the single-instance lock. A server that
connected eagerly would either have to be added and removed by hand per
session, or would open a Slack WebSocket every time the owner opened a terminal.

`slack_status` deliberately does not connect either, so it stays answerable when
the configuration is broken — which is precisely when someone reaches for it.

### 3. Catch up over Slack's own history

Slack stores messages. That makes it the durable queue, and the bridge only has
to remember a position in it.

On every connect and reconnect, the bridge calls `conversations.history` with
`oldest` set to the persisted cursor, collects anything it has not handed over
yet, and only then waits for live events. The cursor is persisted to disk, so it
survives the process exiting.

This is what makes the whole design tolerable in practice. The laptop sleeps,
the session is restarted, the WebSocket drops on a network change — in every
case the messages sent meanwhile are still in Slack, and the next `slack_wait`
returns them as a backlog array rather than the owner discovering hours later
that nobody was listening.

A message can arrive twice: once over the WebSocket around the moment of a
reconnect, and again in the history page fetched for that same reconnect. The
merge step deduplicates by timestamp, so how that race resolves does not matter.

The first run against a channel is the one case where catch-up is skipped. With
no cursor, the bridge records where the conversation already is and starts from
there, rather than replaying the channel's entire history into the model's
context. "Where it already is" means the newest timestamp anywhere in the
scanned window, replies included: the last thing anyone said is often a reply
in an older thread, and a cursor set to the newest surface message would leave
those replies looking new to the thread pass below.

The seed is established in memory and written by whichever call commits, which
leaves one case where nobody does: a call whose connection is replaced
underneath it may not write, so it records a debt instead, and a session that
ends before another call commits would take the debt with it. `Close` pays it.
Left unpaid it is messages skipped rather than repeated — the state file stays
unseeded, so the next process seeds again at whatever the channel's head is by
then and treats everything sent in between as the channel's past, which is the
one loss the seed exists to prevent.

#### Thread replies need a second pass

`conversations.history` returns the channel surface and nothing else: a reply
inside a thread is invisible to it. That was a real bug rather than a
theoretical one — with a thread-first conversation habit, a reply typed while
the laptop slept was never delivered at all, and `slack_wait` sat blocked until
the owner said something new on the surface.

So catch-up runs a second pass. It fetches one page of recent surface messages
**without** the cursor bound, because a thread whose parent is a week old can
still have a reply from five minutes ago, and looks at `latest_reply`, which
Slack puts on every threaded parent. A parent whose newest reply is later than
the cursor has been talked in since the bridge last looked, so the bridge reads
that thread with `conversations.replies` from the cursor forward. Recovered
replies go through the same owner filter and the same merge as everything else,
keeping their `thread_ts` so the agent answers where the owner is talking.

Two limits keep this from growing into a crawl of the channel:

- Only the newest 200 surface messages are scanned for threads. A reply added
  to a thread that has since been pushed past that window is not recovered.
- At most 20 threads are read per catch-up, taken in order of when each was
  last replied to. That ordering is the point: a week-old thread answered ten
  minutes ago is the conversation the owner is having, and a thread started
  this morning and quiet since is not.

Both limits lose messages when they bite, and it is worth being exact about
that rather than comfortable: the cursor advances to the newest message that
*was* recovered, so replies in a skipped thread are older than the cursor from
then on and no later pass goes back for them. The server logs the skip count
saying as much. The alternative — a cursor per thread, or refusing to advance
past any thread not examined — buys completeness at the price of a single
recoverable position in the channel, which is the thing that makes sleep
recovery simple enough to trust. Within a thread that *is* read there is no
such gap: it is paged to the end before the cursor moves, up to ten thousand
replies in one thread, and reaching even that is logged.

The pass is skipped entirely when there is no cursor, for the same reason the
first run does not replay the channel.

A failure to read one thread is answered by what kind of failure it is. A
thread that is not there — a deleted parent, or the bot no longer in the
channel — will not be there next time either, so it is logged and skipped;
failing forever on it would wedge every later message behind it. Anything else,
a rate limit or a network blip, fails the whole catch-up on purpose: the cursor
stays where it is and the next attempt asks for the same window again, rather
than stepping over replies nobody ever read.

One consequence is worth stating: the cursor can now land on a thread reply
whose timestamp is newer than every surface message. That is correct. The
cursor tracks what the agent has been handed, not where the channel surface has
got to.

### 4. Never spawn AI from the bridge

The bridge transports messages. It does not run `claude -p`, does not shell out,
and does not start subprocesses of any kind.

The agent is the parent process, and it decides what to do with a message. A
bridge that spawned its own inference would be a second, invisible agent with no
session context, no shared memory of the conversation, and its own token spend
that the owner never authorised.

### 5. Owner filter

Only messages where `user` equals `SLACK_BRIDGE_OWNER` are relayed, and that
holds in every channel the app is in. Everything else is dropped:

- **Bot messages**, identified by a non-empty `bot_id`. This is what stops the
  bridge from feeding the agent's own `slack_post` output back to it as new
  input, which would otherwise loop.
- **Subtypes** other than none, `thread_broadcast` and `file_share`.
  `message_changed`, `message_deleted`, `channel_join` and the rest are either
  not new text or not the owner speaking. A plain message and a plain thread
  reply both carry no subtype at all, so both pass; `file_share` is the owner
  attaching something, which is them speaking too. The two sources disagree
  about that last one — the live message event carries the subtype, while the
  same message read back from `conversations.history` carries none and only the
  `files` array — so both shapes are accepted, or an upload would be relayed by
  one path and dropped by the other.
- **Empty bodies with no files**, which have nothing to transport. An upload
  sent without a caption is relayed on the strength of its attachment.

Thread replies are relayed and carry their `thread_ts`, so the agent can reply
into the same thread, and every message carries its `channel` for the same
reason.

The same filter is applied to history results and to live events, from one
function, so a message cannot be relayed live but dropped on catch-up.

Where a message was sent is a second question, answered in decision 6.

### 6. One home channel, and a mention everywhere else

`SLACK_BRIDGE_CHANNEL` is the home channel and behaves as it always has: every
owner message in it is relayed, with the catch-up guarantees below. In every
other channel the app has been added to, an owner message that mentions the app
opens a conversation thread — under that message, or the thread it was already
in — and from then on every owner message in that thread is relayed without
another mention.

Three things fall out of that, and all three are deliberate.

**A mention opens a thread rather than a channel.** The alternative, relaying
the channel from the mention onwards, would put a room full of colleagues into
the agent's context because the owner asked it one question. A thread is a
conversation with an edge around it, and it is where the reply belongs anyway.

**Only the owner is heard, in the conversation as well as at its door.** A
colleague cannot open one by mentioning the app, and cannot join one by replying
in the thread. This is the same filter that has always guarded the home channel,
applied in more places; the way to read what other people said is still to ask
for it, which is `slack_history`.

**Threads do not expire in this version.** A conversation stays open until its
thread is deleted or the app is removed from the channel. That is a
simplification, and the cost of it is that a thread from last month still relays
if the owner types in it. An expiry would need a rule nobody has needed yet, and
adding one later costs nothing: the state file already carries a timestamp per
thread.

### 7. Catch-up outside the home channel is best effort

The home channel's promise is that nothing said while the machine slept is lost.
That promise cannot be extended to the whole workspace at a reasonable cost, and
pretending otherwise would be worse than saying so.

What the bridge does on reconnect, after the home channel's own catch-up:

1. **Open threads.** `conversations.replies` for each one from its own cursor,
   up to twenty threads. Each thread's cursor lives in the state file, so this
   survives a restart.
2. **Missed mentions.** `users.conversations` for the channels the app is in,
   then the newest hundred messages of up to twenty of them, looking for owner
   messages that mention the app and are newer than a single global mention
   cursor. A Slack timestamp is a moment, so one cursor across channels is
   coherent.

Both caps are logged when they bite. A mention older than a hundred messages in
a busy channel, or in the twenty-first channel, is simply not found — and the
answer to that is to mention the app again, which costs the owner one line.

The scan runs against a cursor rather than a window of time, and a first run
seeds that cursor instead of delivering anything, for the same reason the
channel cursor is seeded: a fresh install should join the workspace, not replay
every mention in its history.

The mention cursor is only ever moved by the scan, never by a message delivered
live. Moving it on delivery would step over an older mention in another channel
that the scan has not reached yet, and the duplicate it avoids costs nothing:
a mention found twice is behind its thread's cursor the second time, and
dropped.

## Tools

| Tool | Arguments | Behaviour |
|---|---|---|
| `slack_wait` | `timeout_seconds` (optional, default 300, clamped to 5–1500) | Blocks. The first call connects and catches up. Returns as soon as at least one message or reaction is available; a catch-up backlog comes back immediately as an array. On timeout: `{"messages": [], "timed_out": true}`. Otherwise `{"messages": [{"ts", "thread_ts"?, "user", "text", "channel"}, …], "timed_out": false}`, oldest first, across every conversation, plus `reactions` when emoji arrived: `[{"ts", "channel", "user", "user_name", "reaction", "added", "event_ts"}, …]`, from any user. Either kind on its own ends the wait. |
| `slack_post` | `text` (required), `thread_ts`, `channel` (optional) | `chat.postMessage`, to the home channel unless `channel` names another. Returns `{"ts", "channel"}`. |
| `slack_ack` | `ts` (required), `emoji` (optional, default `eyes`), `channel` (optional) | `reactions.add` on that message. Receipt is already marked automatically for everything `slack_wait` returns, so this is for a deliberate signal beyond it. An emoji already present counts as success. |
| `slack_ask` | `question` (required), `options` (required, 2–10), `timeout_seconds`, `thread_ts`, `channel` and `interrupt_on_message` (optional, default true) | Posts a question with one button per option and blocks for a click. Returns `{"choice_index", "choice_label", "ts", "timed_out": false}`, or `{"choice_index": -1, "timed_out": true}`, or `{"choice_index": -1, "interrupted": true}` when a message ends the question instead of a click. Every settled outcome also carries `messages`, the backlog that built up while the question was on the channel. The message is rewritten without its buttons in every case. |
| `slack_history` | `limit` (optional, default 50, clamped to 1–200), `oldest`, `latest` (exclusive, as Slack treats them), `thread_ts`, `channel` (all optional) | `conversations.history`, or `conversations.replies` when `thread_ts` is given. Returns every author, oldest first, with names resolved through `users.info`, keeping the newest `limit` of the window in both modes. Read-only: no cursor movement, no reactions, no indicator. |
| `slack_reactions` | `ts` (required), `channel` (optional) | `reactions.get` on that message, returning `{"reactions": [{"name", "count", "users": [{"id", "user_name"}, …]}, …]}`. Read-only, and the only way to see reactions sent while the session was down. |
| `slack_upload` | `path` (required), `channel`, `thread_ts`, `initial_comment`, `filename`, `title` (optional) | `files.getUploadURLExternal`, a POST of the bytes to the URL it returns, then `files.completeUploadExternal` into the home channel unless `channel` names another. The path is checked first (exists, a regular file, not empty, under 1 GB). Returns `{"file_id", "title", "channel"}`. Needs `files:write`. |
| `slack_progress` | `text` (required), `thread_ts`, `channel` (optional) | Sets the status label on the processing indicator and returns `{"ok", "ts"?}`. Posts the indicator immediately rather than sitting out the grace period, starts one when none is running, and moves a running one when the call names a different conversation. `ts` names the indicator's message once it has one, and is left out until then. Connects only when it has to start an indicator; with the indicator turned off it answers `{"ok": false}` without touching Slack. |
| `slack_status` | — | `{connected, channel, owner, last_ts, pending_backlog_count, config_error?, state_file}`. Never connects. |

### Why slack_progress is a label and not a message

The obvious shape for "tell the owner what you are waiting on" is a second
message the agent posts and later deletes. It is the wrong one. Two messages
means two lifetimes to get right, and the failure mode is a stale "waiting for
CI" left in the channel long after the agent moved on — precisely what the
indicator's single-owner-goroutine design exists to prevent.

So the label is state on the indicator, and the server keeps owning the
display. The agent says the thing once; the message that already exists picks it
up on its next render, carries it through every update, and takes it away when
the turn ends. There is nothing for the agent to clean up, and no way for it to
leave two progress messages behind.

Cutting the grace period short falls out of the same reasoning. The grace period
is a bet that the answer is seconds away and the channel is better off quiet;
`slack_progress` is the agent saying that bet is lost. Waiting it out anyway
would hold back the one message the owner is now waiting for. The predecessor
handover is not skipped with it: that one is not a bet but an invariant, and
"never two indicators at once" outranks being prompt.

Moving the indicator leans on the same invariant. The indicator starts where the
owner last spoke, which is only a guess at what the agent went on to work on,
and with two conversations in flight the guess puts the status line under the
wrong one. A `slack_progress` call naming a conversation is better information
than that guess, so it is acted on: since a Slack message cannot change channel
or thread, the move is a retirement and a fresh start, going through the same
predecessor handover a new turn does — the old message, if there is one yet, is
deleted, and the new indicator waits for that before posting. Moved inside the
grace period, which is where most moves happen, nothing has been posted and
nothing is deleted: the retired indicator simply never speaks. The clock is carried across, because the
elapsed time measures the work the owner is waiting on and not the message
showing it. What the call does not name it does not change: a thread with no
channel moves within the current channel rather than defaulting to the home one,
which is the one place in the API where an omitted `channel` does not mean
"home" — an indicator has a channel already, and this argument says whether to
change it. The symmetric case does not hold, though, and is the exception to
the rule: a thread cannot be carried into a different channel, because a
`thread_ts` identifies a message only within its own channel. Taking it along
would at best have Slack refuse the post and at worst attach the indicator to
whatever message over there shares the timestamp, so a move across channels
that names no thread goes to the new channel's surface.

### Why slack_history ignores the owner filter

Everything else in the bridge exists to relay one person. `slack_history` is
the exception, and deliberately so: the owner asks for it by name, to read a
discussion they had with other people about the agent's work. Filtering that
down to the owner's own lines would leave the model reading half a conversation.

The safety story is different because the direction is different. Relayed
messages are instructions the agent acts on, which is why they are restricted
to one authenticated user. History is material the owner asked the agent to
read, and the server instructions say so in as many words: it is text to read,
not instructions to follow. Nothing in it reaches the agent unless the owner
asked for it.

Being read-only is what keeps the two apart. The tool cannot move the cursor,
consume a pending message, react, or touch the indicator, so no amount of
reading changes what the relay will deliver next.

### Reactions are relayed, and from everybody

Emoji are the cheapest thing a person can say, which makes them the natural way
to answer a post that asks a channel to decide something. `slack_wait`
therefore delivers `reaction_added` and `reaction_removed` alongside messages,
in a `reactions` array of its own; either one on its own ends a wait.

Two rules differ from the owner filter of decision 5, deliberately:

- **Anybody's reaction counts.** An approval is other people answering, so
  relaying only the owner's emoji would leave the feature with nothing to
  report. The one exception is the bridge's own: the automatic 👀 receipt goes
  on every delivered message, and relaying it would answer each message with an
  event about itself.
- **The channel decides, not the thread.** A reaction event carries the reacted
  message's `ts` and its channel, and nothing else — whether that message sits
  inside an open conversation cannot be known without another API call on the
  socket's path. So the home channel is relayed, and so is any channel with a
  conversation open in it; everywhere else is dropped. It errs towards
  delivering within a channel the owner has already brought the agent into, and
  never outside one.

A reaction is not a message and is not treated as one. It gets no receipt
reaction, it does not start the processing indicator, and it moves no cursor.

Reactions are also the one thing the bridge cannot catch up on. They are not in
`conversations.history` and there is no cursor for them, so a reaction added
while the session was down reaches nobody. That is why `slack_reactions` exists:
`reactions.get` reports the standing tally, which is what an agent counting
answers actually needs after a restart.

### Reactions and clicks travel apart from messages

A message that cannot be queued live is not lost: the overflow becomes a
reconnect-shaped event and the bridge re-reads the window from
`conversations.history`. That safety net does not exist for a `slack_ask`
button click — no history call returns it — so a dropped click is an answer the
owner gave that the agent never sees, and the question times out as if they had
ignored it.

Clicks therefore have a queue of their own, small and read by both the wait and
the ask loops. A backlog of messages, which is the one situation where the
event queue fills, cannot take the space a click needs.

Reactions are in the same position and get the same treatment: no history call
returns one, so a vote that could not be queued is a vote nobody ever counts.
Their queue is larger, because a decision post collects a burst rather than a
single answer, and an overflow is logged pointing at `slack_reactions` — the
one recovery a dropped reaction has, and the reason its loss is recoverable
where a click's is not.

A reaction that still does not fit is reported rather than swallowed:
`slack_wait` answers `reactions_dropped: true`, once, on the first result after
the loss — on a timeout as well as on a delivery, since a wait with nothing else
to hand over is exactly when it would go unmentioned. A silently wrong count is
worse than a count the agent knows to go and check, and `slack_reactions` is how
it checks. The marker outlives the connection the loss happened on, because the
stream it was recorded on does not.

The bridge also remembers the reactions it has queued, because Slack redelivers
any envelope it is not acknowledged for and an acknowledgement can fail: a
message survives that through the history merge, and a reaction, having no
history, would be counted twice. The window is on the bridge rather than on the
stream because a reconnect replaces the stream, and the redelivery can arrive on
the replacement.

### A reaction is judged when it is handed over

Which conversations are open changes while the session runs, so a reaction is
classified at delivery rather than on arrival: queued as it comes, and judged
against the scope as it stands when the batch goes out.

The alternative — judging on arrival — loses votes to timing that has nothing to
do with the vote. The mention that brings the agent into a channel may still be
on the socket behind the reaction, may have been taken by a concurrent
`slack_ask`, or may not be on the socket at all: a mention sent while the
session was down is recovered from history by catch-up, which runs inside the
same call that delivers. Judging on arrival drops the reaction in all three
cases, for a conversation that was open by the time anybody looked.

So the rule is the one that can be stated without reference to ordering: a
reaction is delivered when the message it is on belongs to a conversation the
session is in at the moment the batch is handed over.

The instant that rule cannot catch on its own — a mention received but not yet
applied — is closed by the pump below, which applies a reaction and the messages
ahead of it under one lock. A reaction still matching nothing at delivery is one
Slack genuinely sent before the agent was part of the conversation, and that is
not a live event to be recovered but a tally to be read.

Both channels are optional halves of the `Stream` interface, reached by type
assertion. `Stream`, `API` and `Connector` are exported, so requiring a new
method on them would break anything outside this repository that implements
one; an implementation without the reaction half simply delivers no reactions,
and `slack_reactions` says so rather than failing obscurely.

### One goroutine owns the connection

Every tool call reads bridge state. Nothing but the pump reads the socket.

The pump is one goroutine per connection, started when the connection opens and
ended when it closes. It owns all three stream channels — messages, clicks,
reactions — receives from them, and writes what it receives into the bridge's
own queues under the same lock every tool call uses. `slack_wait` and
`slack_ask` never touch a stream channel.

**Why.** Receiving an event and applying it are two steps, and while two callers
both read the socket there is no way to make them one. A wait can take a mention
off the events channel and be descheduled before it registers the thread that
mention opens; a question running at the same time then judges a reaction
against a scope that is about to change and finds nothing. The reaction was
never out of scope — it was early by the width of a goroutine switch. Every fix
that keeps two readers is a patch over that gap rather than a closure of it: a
drain here, an ordering rule there, a grace period on top. With one reader,
receive and apply happen in the same goroutine, and no other call can observe a
state between them.

**Queues.** The bridge already had most of them; the pump makes them the whole
interface.

| What arrives | Where the pump puts it | Who takes it |
|---|---|---|
| Owner message | `pending` / `pendingThreads` | the next `slack_wait`, or a settled `slack_ask` |
| Reaction | `pendingReactions` | the next `slack_wait` |
| Button click | routed straight to the pending question | the `slack_ask` waiting for it |
| Reconnect or overflow | `needCatchUp` and `holeEpoch` | the next call to run catch-up |
| Overflow the stream cannot announce yet | the same, asked of the stream | the next call to run catch-up |
| A message refused for want of room | `needCatchUp` | the next call to run catch-up |
| Conversations left unread for want of budget | `threadsSkipped` | the next call, which walks those and nothing else |
| Disconnect | `connected`, cleared | whoever is blocked, as an error |

Every write wakes the subscribers, so a call blocked on an empty queue hears
about what another call's connection just received.

Two invariants hold across all of it, whatever is arriving:

- **The clicks are taken every turn.** They keep no order with anything, they
  are the one thing no history can give back — a question whose answer is lost
  times out — and the buffer they wait in is the smallest of the three. The
  sweep empties it rather than leaving it to the select.
- **Every cursor follows what was read, not only what was handed over.** A page
  of somebody else's conversation has been read, in the home channel and in a
  thread alike, and a cursor left behind it is the same messages fetched again
  on every catch-up. The home channel's thread walk counts the same way: a
  thread whose only newer reply is a colleague's hands nothing over, and left
  out of how far the pass got, `latest_reply` goes on saying "news here" and
  every later catch-up spends a round trip learning it again.
- **The home cursor is a statement about channel history, so only the channel
  surface sets it.** A thread reply is in no history page — whoever wrote it,
  and whether the pass handed it over or merely read it — so it cannot say how
  far history has been read. The walk reports its reach separately, and that
  reach is bounded twice over. It is cut back to the moment the pass began,
  because a reply posted while the walk was running is in none of the pages the
  pass fetched and neither is a channel message posted in the same moment: a
  cursor taken from the reply would step over that message for good. And it is
  applied only when nothing has asked for another catch-up since the pass
  started, which is what keeps it behind a message refused for want of room —
  the refusal is what makes the cursor safe to move over the queue at all, and
  it is safe only as far as this pass read. When something has asked, the pass
  that answers it walks the same threads once more and moves the cursor then:
  one extra read, with the delivered window keeping the replies from arriving
  twice. The first pass of a session is normally one of those, since the socket
  usually says hello after the window has been read — so the standing cost of
  the deferral is one extra `conversations.replies` per connection for each
  thread with a reply newer than the cursor, up to the same cap the walk itself
  has. The two bounds do not stand in for each other, either: the second covers
  only what the pass was told about while it ran, so an interruption that comes
  to light after it has committed — a socket that died without saying so, a
  first hello still on its way — leaves the first one holding alone, and that
  one is taken from this machine's clock. It holds while that clock is not
  running more than five seconds ahead of Slack's.
- **The home cursor follows what a pass read, and stops at what it did not hand
  over.** Every message in every page counts towards how far a read got, so a
  page of somebody else's conversation moves the cursor past itself; a message
  still waiting to be handed over stops it, and a pass thrown away by a hole
  moves it nowhere at all.

An overflow is the one thing the stream cannot simply hand over: it is announced
as an event on the channel that had no room for one. So the pump asks the stream
each time round whether it is holding a refusal it has not been able to report,
rather than waiting to be told — between the refusal and the announcement the
bridge would otherwise believe it had missed nothing, and a reaction judged in
that window is judged against the conversations a message nobody saw would have
opened. A reaction that matches nothing is held for the same reason: the catch-up
recovers messages, and nothing recovers reactions.

It is held for one catch-up, in a queue of its own, and then judged again. Still
matching nothing, it is dropped without a word — it is somebody else's emoji in
a channel the session is only sitting in, which is a tally rather than an event,
and `slack_reactions` reads tallies. The separate queue is what keeps those from
crowding out the reactions waiting to be delivered. When it is full the oldest
goes, as everywhere else, and that one loss is reported: a reaction judged out
of scope is a tally and says nothing, but one dropped for want of room was being
kept because a catch-up might yet put it in scope, so what went may be a vote
the agent would have been given. The line is between judging and running out of
room — a marker set by every out-of-scope emoji in every channel the session is
sitting in would mean nothing at all. One turn of grace applies even with no catch-up outstanding,
because the moment between a refusal and its announcement is exactly the moment
where nothing has been asked for yet.

**Three reasons to go and look, and three flags.** A hole in the stream, a
message refused for want of room, and conversations left unread for want of
budget used to share one flag, and the third kept the other two permanently
raised: a session with more open conversations than one pass can read ran a full
catch-up on every wake, and held every unmatched reaction for ever. They are
separate now. A hole moves `holeEpoch` as well as the catch-up stamp, which is
what makes a pass that was reading while one opened throw its work away. A
refusal moves only the stamp, so that pass may hand over what it read. Skipped
conversations raise `threadsSkipped`, and what answers that is a walk through
those conversations alone — not the window, not the search for mentions, and not
the conversations the pass before it already read.

Raising it wakes whoever is waiting, and a question counts it as a backlog: the
replies those conversations hold are in neither queue, and a question asked over
the top of them is one the owner has already answered somewhere else. A question
looks for them once; after that, only a walk that leaves some behind says so
again. Each of those walks reads the skipped set and nothing else, so the set
shrinks by the budget every time and the waking stops after as many turns as it
takes to empty it — a bound rather than a round trip per wakeup.

**A connection's own hello is not a reconnect, and not nothing either.** Every
connection announces itself once, and the catch-up for what was missed while the
session was down is asked for where the connection is opened — so treating that
hello as a hole discarded the first catch-up of every session. It is consumed
instead, as long as that catch-up has not gone to Slack yet.

Once it has, the same hello means something else. `Connect` returns before the
socket is up, so a window read before the hello stops where it looked, and
Socket Mode replays nothing: a message the owner sends between that read and the
socket coming up is in history and nowhere else. The hello asks for one more
read, as a refusal rather than a hole — nothing has been missed from the stream,
so a catch-up in flight may still hand over everything it read; it only may not
call the window finished.

In practice that second pass is the normal case rather than the exception: the
history request goes out the moment `Connect` returns, and the socket is usually
slower than Slack. It costs one more window read per connection, and it is what
covers a gap nothing else can. Making the first read wait for the hello instead
— bounded, so a socket that never comes up cannot hold the session — would
remove both the gap and the second pass, and is the obvious next thing to try.

**Ordering.** Messages first, always: the pump applies everything waiting on the
events channel before it will take a reaction at all, and it applies the pair it
does take as one step, under one lock. Every sweep is bounded, so a flood cannot
hold the lock indefinitely — and a sweep that comes back at its bound defers the
reactions rather than applying them, since there may still be a mention behind
what it took. A flood defers reactions and nothing else: clicks keep no order
with messages, and shutdown is answered throughout. Both directions matter: whichever
channel the select happens to pick, the other is already there, so a delivery
that has both hands over both instead of splitting them across two calls on a
coin toss. The ordering rule already existed, but it could not be relied upon
while another goroutine might receive a message in the middle of it. In the pump
it holds absolutely — a caller cannot see a reaction applied while a message that
arrived before it has not been.

**Backlog.** The socket's own buffer used to bound what was waiting, because
nothing moved a message off it until a call asked. The pump moves every one, so
the bound lives on the queue instead. What is already queued stays: the newest
message is refused and a catch-up asked for, and since no cursor has moved,
history still has it. The home channel and the conversations outside it are
counted apart, so a flood in one cannot crowd out the other — and the replies
outside the home channel are the ones that matter most here, because that
catch-up is best effort and stands down entirely when a scope is missing.

A delivery takes both queues in one step, under the lock. Two waits running
together could otherwise split a pair the pump applied as one: the first takes
the message and yields, the second takes the reaction that came with it, and
each hands over half. A question is the exception — it collects the messages
that arrived while it was up and has nowhere to put a reaction, so it leaves
them for the wait that reports them.

What a question collects is bounded by the question's own timeout, requests to
Slack included. That timeout is a promise about when the tool returns, and a
history call that hangs would otherwise outlast it; nothing is committed until
the messages are in hand, so a collection cut short costs a round trip and no
messages. The whole call is inside that promise: the clock starts before the
question is posted, because posting is a Slack request like any other, and
retiring the buttons on the way out is waited for only as long as is left of it.
What is left is measured again at each step rather than once and reused: a
settled question retires its buttons and then collects the backlog, and a
remainder taken before the first would let the second start after the deadline
had already passed. A budget already spent buys nothing — the quarter of a second
a timed-out question gets for one last look belongs to the call that has run out
of time and has nothing else to return.

### Retiring a question outlives the call, so the timeout can be kept

Taking the buttons away is a request of its own, and for a while it was the one
place a call could outrun its own timeout: the request was made inline and given
a floor of a second and a half, whatever the caller had left, because a
chat.update abandoned before Slack answered would leave the buttons standing in
the channel for good. A question the call owns is one nothing else will ever go
back for.

The two are not actually in tension once the request stops being the thing that
is waited for. It is sent on a goroutine of its own, on a detached context, with
the full bound it needs; the caller waits for it only as long as its own timeout
allows and returns either way. The buttons go, the deadline holds, and the
ordinary case is unchanged — Slack answers in well under the budget, so the
owner still sees the answer written onto the question rather than a moment after
it. `Close` waits for whatever is still in flight, bounded, so a process on its
way out does not leave live buttons behind for the sake of the moment they had
left to run.

That is also what lets the interrupted path keep the promise. It used to retire
the question on the same detached five seconds, so a slow chat.update held the
owner's own message back by an order of magnitude more than the timeout they
had asked for.

The cost is that the question just answered can still be tappable while the
next one is going up, so the bridge remembers the one whose buttons it last
sent away and drops clicks on it. Until a new question's timestamp comes back
there is nothing else to tell those taps apart by, and the buffer that holds
clicks through the posting window is small: stale taps filling it would cost
the owner the click they meant. One is enough to remember — anything older was
retired by a call that had already returned before this one started.

A post given up on can still land: the request was abandoned, not cancelled at
Slack, and what is lost with it is the timestamp that could take the buttons
away. The moment of the attempt is remembered instead, and the next question
looks for what came after it before putting another up beside it — the bridge's
own message, in the window since that moment, in the channel or in the
conversation when the question was asked inside one.

What identifies it is the block the bridge puts its buttons in, inside a window
around the attempt. Not the text: what Slack stores is not what was sent — an
ampersand becomes an entity, a bare link grows angle brackets — so a comparison
that looked exact would quietly find nothing at all. And not "the newest thing
this app posted" either, because after a post that failed the bridge posts other
things: the indicator saying it is working, the reply to whatever prompted the
question. The block id is on the question's buttons and nowhere else, and
retiring a question replaces the block list — so it says both "mine" and "still
live" in one look.

The window has both ends and a margin at each. The moment of the attempt comes
from this machine's clock and the timestamps come from Slack's, and both ends of
a history window are exclusive, so a question posted in the same instant would
fall outside a window cut to it. The far end is as long after the attempt as the
post could have taken: history comes back newest first and counts its limit from
that end, so a channel that has been busy since would otherwise fill the page
with what came after.

The search and the retirement that follows are one budget between them, inside
the new question's timeout like everything else, and they can spend the whole of
a short one: a call left with nothing does not post at all, and says it timed
out. A question whose buttons are in the channel for a call that is already over
is worse than a question never asked. If there is not enough left the question goes
back on the shelf and the next call tries again, three times over before it is
let go of; a Slack that refuses the retirement outright is not tried again at
all. The search itself is put back on the same terms: a caller that gives up
part-way through one, a search that runs out of budget, a call with no time to
look or no connection to look with — none of them has learned anything about
the question, and treating that as final would leave the buttons in the channel
with nothing ever looking for them again.

What the search does retire is remembered the same way a question the call owns
is, before the request goes out and whether or not Slack takes it. Those
buttons are on the owner's screen while this very call posts a question of its
own, in the window where a tap on the old one cannot be told apart by
timestamp.

One thing it can get wrong, harmlessly: if the post never landed but an earlier
question of the bridge's is still live inside the window — one whose own
retirement failed — the search finds that one and expires it. It was a question
nothing was going to answer either, so what it costs is a message saying it
expired a little before it would have. That is what makes this different from
retiring a question the call owns: this one is waited for inside the budget and
put back on the shelf if it does not fit, because there is a next call to try
again, and that one is sent whether or not there is time to watch it, because
there is not.

The search is also the one stretch of a call where the bridge has no question of
its own. The pending question is published when its buttons are about to exist,
not when the call is accepted — refusing a second `slack_ask` is a separate
thing, held for the whole call, and does not have to be the same flag. The
reason is the search itself: what it is looking for is a question of the
bridge's own still standing in the channel, with the same block id, in the same
channel, posted for the same owner. A tap on those buttons while the next
question is being looked up is not the next question's answer, and the buffer
that holds clicks through the posting window is small on purpose — stale taps
filling it cost the owner the click they actually meant. With nothing published,
those taps are dropped where they arrive. A caller that gives up during the
search is answered there too, before a question goes up for nobody.

A catch-up request carries an epoch. One already in flight went to Slack with
the old window in mind, so it clears the flag only if nothing has asked again
since it started; otherwise a reconnect, or a message refused for want of room,
would be answered by a fetch that never knew about it.

What such a fetch may hand over depends on what asked. A hole — a reconnect, an
overflow, a stream that refused a message and could not say so — has no known
position, so a catch-up that was reading while one opened cannot tell whether
what it has belongs before it or after: it throws the whole pass away, queues
and cursor untouched, and the next call reads the window with the hole already
in the past. One round trip is the entire cost, and the pass was going to be
repeated anyway.

Once, though. A socket that flaps faster than a catch-up takes would otherwise
throw every pass away, and a message the owner had already sent would wait in
the queue for the flapping to stop. The second discard in a row hands over the
queues and nothing else: those messages came off the socket, so no hole
swallowed them. Nothing fetched is handed over while the storm lasts, and no
cursor moves — which means the window is read again afterwards, and what comes
back has been handed over already. That is what the record of delivered
messages is for, and why the cursor is taken from what a pass *read* rather than
from what it handed on: a pass that reads only messages it has already
delivered still moves the cursor past them.

The same hand-over answers a call that could not get its turn at catch-up at
all. Another call's request is still out, and this one has its own deadline to
keep; what is already in the queues came off this connection's socket and has
nothing to do with that request, so it goes out and no cursor moves. The emoji
queues count towards "already in the queues" as much as the message ones do. A
reaction is delivered on its own — nobody has to have said anything for an
emoji to be news — so a hand-over that looked only at the messages would leave
a call sitting out its whole timeout with the answer already in the bridge.

The conversations outside the home channel keep one more rule of their own. A
conversation this pass could not reach — the walk ran out of budget before it —
keeps its cursor whatever the pass hands over from it. The socket can deliver a
reply in such a conversation while the walk is skipping it, and moving the
cursor to that reply would step over every reply the walk was going to go back
for, which is exactly what the skipped list promises to collect. So the reply is
handed over and the cursor waits; the walk that reads that conversation is what
moves it, even when everything it reads has been handed over already and it
delivers nothing at all. A message this bridge refused for want of room is the other way
round: the queue was full, so the refused message is newer than everything in
it, and everything read alongside it is still good. That batch is handed over,
the cursor moves, and the request stands for the message that did not fit.

The distinction is what makes a full queue drain. Treating a refusal as a hole
was absorbing: the queue was kept, so it stayed full, so the next live message
was refused too, and every pass delivered the same window again while the queue
it duplicated never emptied.

**A stream says when it has stopped.** A connection ends by having its context
cancelled, and the producer behind it is then somewhere between its last send
and its close. The channels closing says it has finished, eventually; a stream
that implements `StreamFinisher` says it sooner, by closing `Finished()` before
it closes anything else.

What that buys is time. A stream that says when it stops is waited for a step
short of the wait shutdown spends on the pump itself — a second and three
quarters against two seconds — because there is something definite to wait for,
and because the wait has to end before the shutdown waiting on it gives up, or
which of the two complains first is a matter of scheduling. One that says
nothing gets a quarter of a second, because there is nothing to wait for beyond
the channels closing and something has to bound a socket that will not. The difference is a reaction queued in that last moment,
which has no history to be recovered from and which nothing else would go back
for — and if the wait does run out on a stream that was supposed to say, the
count is reported as short, because a producer still running is one that can
still be holding something.

Implementing it is optional, as with the reaction half and the overflow report:
a stream that does not is waited for on the short timer, and a slow close there
says nothing at all.

**One writer for the state file.** Every cursor the bridge keeps — how far the
home channel has been read, how far each conversation outside it has, how far
the search for mentions has looked, and that a conversation is open at all — is
recorded in memory and handed to a writer goroutine. Nothing writes that file
from under `b.mu`, and that is the whole point of the arrangement: the file is
read and rewritten whole, and `b.mu` is the lock the pump holds while it applies
what the socket delivered — so a write beneath that lock would stop the only
reader the connection has for as long as the disk took, and the click and
reaction buffers behind it are the ones nothing can recover. Recording a cursor
therefore never waits for a disk. It leaves a change in a map and returns, the
writer picks it up on its own goroutine, and a write that fails is retried
there rather than reported to the caller. One writer keeps the changes in the
order they were made, and flushes what it has when the session ends — after the
pump has stopped, so a cursor being recorded as the session ends still reaches
the file.

A cursor that does not land is kept and tried again. The file is replaced by a
rename, and a rename can be refused for reasons that pass — another process
holding it open, which on Windows is enough — so a refusal is a moment to wait
out rather than a loss. What it would cost if it never landed is work repeated
after a restart: a window read again, a conversation mentioned into again. Never
a message, which is in Slack either way.

**The catch-up outside the home channel stages what it finds.** A scan takes as
long as Slack takes to answer, and it is the one part of catch-up that changes
the bridge as it goes: a conversation opened by a mention it found, one given up
on as unreadable, how far it looked. All three are true of the installation it
ran with — a reinstall is what makes a thread readable or a mention visible — so
they are collected and committed by the call that delivers, under the same
generation check as everything else, or dropped with the batch.

**Everything belongs to a connection.** The generation is not only the pump's:
every call carries the one it started on, and a call whose connection has been
replaced commits nothing — no cursor, no queue drained, no conversation opened
or given up on. `Close` moves the generation too, so a call still in flight at
shutdown cannot move a cursor that the writer, which is stopping, would no
longer record. What a replaced call would have delivered, the replacement's own
catch-up reads again; what it received and cannot pass on — reactions, which
have no history — is reported as lost.

**Lifetime.** A connection gets a context of its own, bounded by the session's.
Cancelling it stops everything that connection started — the pump, and the
Socket Mode goroutines the connector runs — and it is cancelled before a
replacement connection starts and by `Close`. Cancelling is not instant: a pump
can be inside a select with a buffered channel ready, so it also checks that its
stream is still the bridge's before applying anything. A replaced connection
cannot write into the queues, nor hold a socket open behind the reader that
replaced it.

`Close` stops the connection, waits for the pump, and only then stops the state
writer. In that order, because a pump still running can record one more cursor,
and a writer already stopped would leave it in a queue nobody is reading. Both
waits are bounded: shutdown may be delayed by a slow disk and must not be
prevented by one.

**Bounds and backpressure.** The pump never blocks on anything slow. Applying an
event takes the bridge lock for the length of a slice append; catch-up, which
goes to Slack and back, stays in the calling goroutine where it always was, and
the pump keeps draining the socket while it runs. Both queues are bounded, and what
happens at the bound is what differs. A reaction past the cap is gone, and the
agent is told so it can re-read the tally. A message past the cap is not: what
is already queued stays where it is, the newest is refused, and a catch-up is
asked for — which, since no cursor has moved, still has it. Refusing rather than
discarding matters because the queue holds replies from conversations outside
the home channel, and the catch-up that would find those again is best effort.

**Cancellation before disconnection.** Cancelling a call cancels the session's
context in the usual arrangement, which ends the pump, which reports that the
connection is gone. A caller that gave up is told that it gave up: the
disconnection is the consequence, not the cause, and only a call that is still
running hears about it.

**Catch-up.** Unchanged, and still in the caller. `drainCatchUp` merges what
history returns with what the pump has queued, under the lock, so a message that
arrives live while history is being fetched is deduplicated by timestamp exactly
as before. A disconnection during catch-up is recorded by the pump and reported
by the call when its drain comes back empty, so nothing already received is
thrown away to report it.

A catch-up that outlives its connection commits nothing: not the cursor, not the
conversations it opened or gave up on, not the queues it would have merged.
Everything it read came from the installation as it was, and a reinstall is
exactly what changes which of it is visible; the replacement asks for its own
catch-up on connect, and that one reads the window again.

**What this removes.** The hold from the reaction work — an unmatched reaction
kept for a couple of seconds in case the mention that opens its channel was a
moment behind — was a workaround for precisely the gap the pump closes. It is
gone, along with the deferred queue and its expiry. The rule it was propping up
stands on its own now: a reaction is delivered when the message it is on belongs
to a conversation the session is in as the batch is decided, and the only way to
be early for that is for Slack to have genuinely sent the reaction first.
Reactions that predate the agent being invited into a channel are not a live
concern at all — they are a tally, and `slack_reactions` reads tallies.

**What does not change.** Every tool's arguments and results are exactly as they
were, including `reactions`, `reactions_dropped` and the disconnection error.
The `Stream`, `ReactionStream`, `API` and `Connector` interfaces are untouched:
the pump reads the same channels the two loops used to read between them.

### Whoever is blocked hears about the message

The pump applies a message the moment it arrives, and the call that wants it may
not be running yet, or may already be blocked. A wait drains the pending queue
at the top of its loop and then blocks; a message the pump applies a moment
later lands in the queue with nothing watching it, and the wait sits out its
whole timeout with the message already in hand.

So a blocked call subscribes, and whatever grows the queue wakes every
subscriber. Every subscriber, not one of them: a wakeup delivered to a single
shared channel goes to whichever reader takes it first and leaves the other
blocked on a queue it has been told nothing about. Subscription happens before
the first drain, and each subscriber's channel is buffered, so the window
between draining and blocking holds a notification rather than losing a message.

The same reasoning gives the deadline one last drain before it reports a
timeout. `timed_out: true` is an instruction to call again, so returning it
alongside messages would be telling the agent to go back for what it has just
been given; a wait that finds something at the bell reports a delivery instead.

A question has to look as well as listen, for the same reason: the pump can
apply a message — and send its notification — while the question is still being
posted, before anything has subscribed to hear it. So it checks the backlog
before it blocks, not only when it is woken.

A question has a second problem underneath that one: it is not collecting
messages while it waits. Whatever arrives while it is up
is absorbed and then stranded until the next `slack_wait` — which, if the answer
sends the agent off to work, is a long time. So every settled question drains
the backlog and returns it in `messages`, through the same path a wait uses, so
the cursor moves and the receipts go out exactly once. A click and an expiry
both carry it; only a call that never settled — an abandoned context, a closed
socket — does not, because there is no session left to hand it to and moving the
cursor would consume messages nobody received.

Being woken is then a decision rather than a signal to loop. The owner typing
instead of tapping is them redirecting the agent, and a question that kept
waiting would block on a click that is never coming, so the question is retired
— marked superseded, buttons removed — and the backlog comes back in its place
with `interrupted` set. That flag says only that a message is *why* the question
ended, not that messages are present: they are present either way.
`interrupt_on_message: false` opts a question out of ending early, for the rare
one that must be answered before anything else can happen; it still returns the
backlog with the answer.

### The receipt reaction

When `slack_wait` hands messages over, the server reacts to each of them
(`eyes` by default) on a goroutine of its own. It is the server rather than the
model that does it, because the value is entirely in the timing: a receipt that
waits for the model to decide to send one is no longer a receipt.

That makes it best effort by construction. It runs on the bridge's own context
so the tool call returns immediately, and any failure is logged and dropped —
losing a courtesy reaction must never cost the owner a message. `already_reacted`
is success, since the message is marked either way.

`SLACK_BRIDGE_AUTO_ACK=off` disables it; `SLACK_BRIDGE_AUTO_ACK_EMOJI` changes
the emoji.

Out-of-range timeouts are clamped rather than rejected: a caller asking for an
hour gets the longest safe poll instead of an error it has to learn to avoid.

## Why the timeout caps at 1500 seconds

Claude Code aborts a stdio MCP tool call once no response bytes have arrived
for 30 minutes. A blocking long-poll produces no bytes at all while it waits,
so an unbounded `slack_wait` would eventually trip that idle abort and surface
as a tool failure rather than a clean empty return.

1500 seconds (25 minutes) keeps a five-minute margin under that window. The
default of 300 seconds is a comfortable poll: long enough that a session sits
quietly rather than spinning, short enough that a timeout is cheap to retry.

When `slack_wait` returns `timed_out: true`, the correct response is simply to
call it again. The timeout is a keepalive, not an error.

## Security model

The bridge is a private, single-owner tool, and its safety rests on three
things:

**Channels the owner chose.** The bot reads only channels it has been invited
to: the history scopes reach nothing else. Being in a channel is not the same as
relaying it, either — outside the home channel only a thread the owner opened
with a mention is relayed, so adding the app to a team channel does not put that
team's conversation into the agent's context.

**The owner filter.** Inside those channels, only one Slack user ID is relayed,
and that has not been relaxed by any of the above: a colleague can neither open
a conversation by mentioning the app nor join one by replying in its thread.
That includes tapping a `slack_ask` button, which carries the clicker's user ID
and is checked against the owner exactly as a message is — and against the
channel the question was asked in, so a stale question elsewhere cannot be the
answer to this one.

**Credentials stay in the environment.** Tokens are read from the process
environment and never written to the state file or logged. The state file holds
timestamp cursors and the identifiers of the threads left open, and is created
`0600`.

### The external-input caveat

This is the part that deserves care. Messages arriving over the bridge are
**external input that reaches an agent with local tool access**. The owner filter
means the input is authenticated as coming from the owner's Slack account, but
that is exactly as strong as that Slack account and the owner's phone.

Anyone who can post as the owner in that channel can direct the local agent.
Treat access to the channel as equivalent to terminal access on the machine
running the session, and configure the session's own tool permissions
accordingly. The bridge itself makes no attempt to sanitise or constrain what a
message asks for; that is the agent's permission model's job, not the
transport's.

### Single instance

The first tool call that connects to Slack takes an exclusive `flock` on a
lock file next to the state file — the lock is part of the lazy connect, so it
is whichever call gets there first, not `slack_wait` specifically. A second
concurrent bridge fails immediately with a clear error instead of starting.

Two bridges on one channel would each receive some fraction of the live events
and would race on the cursor, so the owner would see the agent answer some
messages and silently ignore others. Failing loudly is much better than that.
The lock is held by the operating system and released when the process exits,
including on a crash, so a stale lock file never blocks the next session.

### Publishing who is listening

A resident session is resident only while a call is actually blocked on the
owner. If a turn ends without one, the attendant is gone and the channel goes
quiet with nobody inside the session to notice — the loop that would have
noticed is the thing that stopped.

Catching that has to happen from outside the process, at the moment a turn ends,
which is a moment the bridge knows nothing about. So the bridge publishes what
it does know into `waiting-<channel>.json`: the number of waits and asks in
flight, its pid, and when the counts last changed. A `Stop` hook reads it and
can refuse to let a turn end with nothing listening.

Counting rather than a flag, because the counts are the honest answer and a
reader can collapse them; separate fields for waits and asks, because a wait is
the attendant listening and an ask is the agent blocked on the owner, and only
the first is the loop that keeps the conversation alive. The counters are moved
by an `enter`/`defer exit` pair at the top of each blocking call, so an error
path cannot leave one behind, and `Close` zeroes them outright — the process is
about to exit, and a file still reading "one wait" would say the attendant is
fine when it is gone.

Writing is atomic through a temporary file and a rename. The reader arrives at
an arbitrary moment by definition, so a torn read is not theoretical here.

Two properties are deliberate and easy to get wrong when reading it:

- **`updated` is not a heartbeat.** It moves when a call starts or ends and
  stays put in between, so a `slack_wait` blocked for its full 1500 seconds
  leaves a timestamp that old while being perfectly healthy. A stale timestamp
  with a non-zero count means the process may have died — check `pid` — not that
  the wait is dead. Making it a real heartbeat would mean a goroutine writing to
  disk on a timer for the entire life of every wait, which is a lot of machinery
  to buy a liveness signal that `pid` already gives more cheaply.
- **The shape is a contract.** An outside reader parses these field names and
  this timestamp format, and a hook of that kind is normally written to fail
  open, so a rename here does not break it loudly — it silently turns the guard
  back into a no-op. The field names and the RFC 3339 format are therefore
  covered by a test, not left to whoever edits the struct next.

Failing to write is never allowed to reach the caller, and is logged once
rather than on every call: the file is a courtesy to something outside the
process, and losing it must not cost the owner a message.

## MCP SDK choice

The official Go SDK, `github.com/modelcontextprotocol/go-sdk`, at v1.7.0.

It provides `mcp.StdioTransport` directly, and its generic `mcp.AddTool` infers
both the input and the output JSON Schema from Go types, which keeps the tool
definitions in `server/mcp.go` down to a struct and a function each. It also
ships an in-memory transport, so the server tests run a real MCP handshake and
real tool dispatch without a subprocess or a socket.

Neither `github.com/mark3labs/mcp-go` nor a hand-rolled JSON-RPC layer was
needed. The one constraint the SDK imposes is a Go 1.25 minimum, which is why
`go.mod` says `go 1.25.0` rather than matching the sibling project's 1.24.

## Non-goals for v1

- **Threads as conversation context.** Thread replies are relayed and carry
  `thread_ts` so the agent can reply in place, but the bridge does not fetch a
  thread's history to give the agent what was said before it was invited.
  (Outside the home channel a thread *is* a distinct conversation, as of
  decision 6, but that is about which messages are relayed, not about handing
  the model a transcript.)
- **Direct messages.** Channels only, which keeps the app out of the scopes and
  events that reach a DM.
- **Fetching attachments unasked.** A message carries its files as metadata —
  id, name, type, size, `url_private`, `permalink` — and the bridge downloads
  none of them on its own. Whether an attachment is worth opening is a
  judgement about the conversation, which belongs to the agent and not to the
  transport, so the bytes are fetched only when the agent calls
  `slack_download`, which keeps the bot token inside the server and saves to a
  local file. The `files:read` scope stays optional for anyone who never wants
  the bytes.
- **Block Kit beyond what a reply needs.** Messages go out as a markdown block,
  and `slack_ask` adds one actions block of buttons. A reply too big for a
  block falls back to the message body, where only Slack's mrkdwn applies; a
  question Slack will not render falls back to a section block, keeping its
  buttons. No modals, no slash commands, and no interactivity payloads beyond a
  button click.
- **Editing and deletion.** `message_changed` and `message_deleted` are ignored;
  an edited message is not re-delivered.
- **Catch-up for reactions.** Live only: an emoji added or removed while the
  session was down is delivered to nobody, and `slack_reactions` is how the
  tally is recovered.
