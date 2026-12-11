---
status: accepted
---

# Run Executors compile and execute Coral Programs outside the Coral process

Every V8 isolate that compiles or runs Principal-authored source now runs in a **Run Executor**, a process apart from
Coral's control plane. The Coral process starts no V8 isolate. A Run Executor's resource use and failures stay with the
Runs it holds, and Runs can execute on another runtime for a hosted offering. A Run Executor is the same `coral` binary
as Coral. The in-process V8 engine stays only as a test engine.

A Run Executor dials Coral and takes Runs when it has room. A Run that has not started waits in the database, held by no
Coral Instance, and any Coral Instance that has the core role hands it out. The Run Executor numbers its Program's requests and sends them on
one stream per Run; the Coral Instance that holds that stream commits them in chunks, each predicated on the Run's
head. There is no Run Owner: this ADR supersedes [ADR 0018](0018-run-owner-coordinates-each-run.md), whose Run Ledger,
head, chunk predicate, budgets, enforcement point and contract it keeps, and
[ADR 0025](0025-outside-run-requests-reach-the-run-owner-through-the-run-inbox.md), whose Run Inbox it replaces with a
direct commit under the Run's head. [Map #2629](https://github.com/withcoral/coral/issues/2629) holds the reasoning and the options not chosen for
each part, and its tickets hold the limits and names. A proof of concept on a second process, measured by ADR 0018's
load harness, kept the Run Owner's burst performance before the owner was removed.

## Where a Run Executor runs

| Deployment | Run Executor | Memory | CPU |
| --- | --- | --- | --- |
| Desktop (macOS, Linux, Windows), one container, and every deployment by default | Child processes of `coral`, started on demand up to a limit | V8 heap limits only; in a container, Coral's limit sized for the children's heaps | A lower OS priority than Coral |
| Docker Compose, Kubernetes, to scale or to isolate access | Its own container, dialing Coral at one address, with the children turned off | The orchestrator's limit, sized above the heap limits it holds | A lower CPU weight than Coral, never a quota |
| A remote runtime | Behind a bridge: a Run Executor in its own container that drives the runtime | The lower of Coral's limit and the runtime's | The lower of the Run CPU Budget and the runtime's |

Every Run Executor dials Coral. A Coral Instance starts local children unless the operator turns them off, on every
deployment and in the Docker image, so an installation that upgrades keeps running Programs with no new configuration.
It starts at most a small number of them, a count the operator can change, and past it work waits. It admits Run
Executors it did not start on every deployment, and an operator who runs Run Executors in their own container turns
the children off. A local child runs as Coral's OS user with an environment that holds only its time zone, its locale
and its OpenTelemetry settings, so it isolates resource use and failures, not access. A Run Executor in its own
container also isolates access: it has no ingress, no volume, no secret but its credential and the collector's headers,
and no egress except to Coral, DNS and the collector. A bridge also reaches its runtime.

## The link

- **The Run Executor opens it.** One HTTP/2 connection to Coral's one address, whatever stands behind it: a load
  balancer, a Kubernetes Service, a Compose service name, or loopback for a local child. gRPC, plaintext inside a
  Compose network or a cluster and TLS-terminated in front of Coral where it leaves them. The Run Executor never learns how many Coral
  Instances there are, and Coral keeps no list of them. Every stream the Run Executor opens rides its current
  connection, and every call carries its credential as bearer metadata.
- **Coral listens for Run Executors on a listener of its own**, which admits a Run Executor by its credential alone
  (see Authority). It closes each connection after a maximum age: its HTTP/2 GOAWAY stops new streams on it, open Run
  streams finish where they are, and the next streams open on a new connection, which may land on another Coral
  Instance. Coral moves one stream by ending its side of it cleanly, with an OK status and no message; the Run Executor
  reopens that stream at once on its current connection. Any other end means a redial with back-off.
- **Keepalive on both sides.** A peer that stops answering its keepalive closes the connection.
- **The protocol level is checked on every stream open.** A side that sees a level more than one apart closes that
  stream and logs both levels; Coral keeps nothing per connection. A message that breaks the protocol ends the stream
  that carried it, not the link: on a Run stream the Run records Interrupted; on the pull stream the Runs go on.
- **Two streams.** The pull stream, one per Run Executor, is the first stream on every connection. A Run stream, one
  per Run, is the Run's handle. The Run Executor serves nothing.

## The pull stream

- **Hello and Welcome.** The Run Executor opens the pull stream once its compiler is warm, with its random id, its
  protocol level, its free room and its limits. Coral answers with its own level and the Coral Instance's id, and writes
  the Run Executor's lease row.
- **Room is a count the Run Executor reports.** It counts the Runs it can still hold, and it reports its free units
  again each time one frees. Coral subtracts each Run it sends, and stops at zero. A report and a take can cross; the
  Run Executor then holds one unit above its room for a moment and its next report corrects it. Room is the Run
  Executor's own count of what it is willing to hold, not a limit Coral enforces: nothing is refused or put back for
  room.
- **The lease follows the pull stream.** The Coral Instance that holds a Run Executor's pull stream renews its lease on
  a period shorter than the lease; nothing else renews it. When the stream closes, for any reason, the holder stops
  renewing; the lease is the Run Executor's grace to reopen the stream on any Coral Instance that has the core role.
- **Retiring is a report of zero that says it retires.** A Run Executor that must stop, on a signal such as
  Kubernetes' SIGTERM, reports no room and that it retires, and says so again when it redials. It honors what crossed the
  report, keeps the pull stream open while its Runs and the compiles it accepted finish, closes it after the last one
  ends, and exits. Coral sends it no compile once it reads the retire, so steady compiles cannot hold off the exit; a
  compile that crosses the report is served, and one that crosses the close is routed once more. A Run ends by its
  deadline, so the wait is at most the longest Run, when the orchestrator's grace period is at least that long; a
  shorter one ends the Runs still held when it runs out. Coral retires a local
  child that has held no Run and no compile for an idle period by closing the child's stdin, the pipe its token came
  down, which stays open until then; the child treats a closed stdin at any time as that order. Its parent's exit
  closes its stdin too: a retired child whose dial opens no connection exits at once, and the sweeper ends its Runs.
- **Compiles ride it, and take no room.** A compile runs on the Run Executor's one warm compiler, not in a Run's room.
  Coral keeps a small count of its own for each pull stream, its compile room, which bounds the compiles queued on that
  compiler. A compile holds one unit of it until it is answered. A full set of Runs therefore does not stop a compile.
  Compiles that find no compile room wait on their Coral Instance in the order they came, and each unit that frees goes
  to the oldest. A compile whose pull stream ended before it answered waits again at the front.

## The queue and the take

- **Acceptance writes the Run, its package, its time limit and the `run.started` Event**, which records the acceptance,
  not the start; Reef already shows it as execution accepted. It writes no claim, no deadline, no start mark and no
  holder, and no Coral Instance holds a waiting Run in memory. A waiting Run reads `running`; Reef shows it waiting to
  start. One queue, oldest first, across Coral Instances and Workspaces.
- **The room report is the ask, and Coral holds it.** Each Coral Instance runs one take loop for all its pull streams.
  The queue signal and new room mark it dirty; it runs a take at once, and once a longer period while any pull stream
  has room. A take rings nothing, so the loop never wakes itself. Each take picks the pull stream with the most room
  and, in one statement, claims the oldest waiting Runs up to that room and a cap, each with its own claim and its take
  time, skipping rows another take holds. Coral sends them as one message. The loop repeats while Runs wait and room
  remains, so a burst spreads across Run Executors and Coral Instances. A Run Executor never polls, and never reaches
  the database.
- **A taken Run that never starts goes back to waiting.** The sweep clears the claim of a Run with no start mark and a
  take older than a confirmation period, predicated on the claim and the missing start mark; the Run keeps its place. A
  late load from the first Run Executor fails the start's claim predicate and is answered that the Run is not held. No
  Program code has run. Coral logs each put-back with the Run Executor's id and tracks nothing else.
- **Coral never refuses a Run for capacity.** On a full fleet, a new Program compiles and its Run waits in the queue. With no
  room anywhere and work waiting, a Coral Instance that runs local children starts another, up to their limit; an
  orchestrator scales Run Executors in their own container. A Coral Instance is ready without a linked Run Executor:
  [ADR 0043](0043-an-operator-composes-coral-from-instance-roles-and-upgrades-it-one-process-at-a-time.md) says what its
  readiness checks.

## The Run stream

- **The same open for a first open and a reconnect.** The Run Executor opens the Run's stream on its current connection
  with the Run's id, its claim and its level. Coral reads the Run row and answers by it: a held Run with no start mark
  gets the package (the script, the source map, their hash, the value limits, the linked snapshot ids); a started Run
  gets the highest request number committed; a terminal Run, or one whose claim does not match, is told that it ended, or that it is not held.
- **The start.** After the package the Run Executor loads the script into a fresh isolate and says so. The Coral
  Instance that holds the stream rebuilds the Run's actor from the row, runs the authority recheck with it, records the
  start mark, the deadline and itself as the stream's holder in one chunk (the take recorded the Run Executor's id), and
  sends the deadline and the Run CPU Budget. Only then does the Program run. A lost authority fails the Run with
  `run_authority_lost`, and no Program code runs. A Run **starts** when that chunk commits; its deadline runs from its
  start.
- **Requests are numbered by the Run Executor, from one per Run.** Each carries an Invoke, an Emit, a Log or the
  Finish. Coral answers an Invoke at Applied with the result, a rejection, an upstream error or a fatal. Nothing answers
  an Emit or a Log: the Run Executor checks the value against the package's value limits, counts the Run Output Budget
  and fails the Run when it is exceeded, and pauses the Program's next request while more than the Applied cap is
  unconfirmed; Coral confirms at commit. Every kind of Run Executor settles Emit and Log the same way.
- **A rejected output is counted in Coral.** The Run Executor counts each Emission, Log or Final Value it rejects (too
  large, invalid, or past the Run Output Budget). Just before its next request, the Finish included, it sends one
  unnumbered OutputRejected for each kind it rejected since its last request, with the count. Coral counts it in its
  metrics. It is never resent, so one sent while the stream is down is not counted. Coral counts a Tool result it
  refuses itself.
- **A Private or Shared Tool call is a code-performed Invoke ([ADR 0034](0034-every-callable-is-a-tool.md)).**
  - **The Invoke** names the tool and, for a Shared Tool, its revision. Every Invoke that a tool's body makes carries
    its parent Invocation; an Invoke from the Program itself or from module-level code carries none. Coral refuses an
    Invoke whose parent has ended.
  - **Coral's first answer** is Permit, once admission, approval and enforcement allow the call, or a rejection. A
    code-performed Invoke gets no result at Applied.
  - **Complete:** after a Permit, the Run Executor runs the linked module and sends Complete with the JSON value or the
    error. Coral answers Complete at Applied.
  - **Fan-out:** an open code-performed Invocation holds no Fan-out Limit slot, so its children never wait behind it.
  - **Termination:** a recorded termination ends an open code-performed Invocation as `run_terminated`, with no
    dispatch grace period. Its children keep their own outcomes.
- **The committed watermark.** After every chunk commit Coral sends the highest request number committed. The Run
  Executor drops what it covers and keeps the rest for a resend.
- **Finish, Terminate and the end.** Finish carries the Final Value, an absent value, a failure, host terminated, the
  memory limit, the CPU budget, the output budget, or the deadline reached, which the Run Executor sends when it ends a
  Program at the Run's deadline. A recorded termination reaches the Run Executor as Terminate with its reason; the Run
  Executor stops the Program uncatchably, discards the isolate and sends Finish. Coral's last message on every Run
  stream says how the Run ended, or that it is not held; a request for a Run that ended is not a violation.
- **A Run Executor keeps a disconnected Run until the Run's deadline.** It keeps redialing, and the Program keeps
  running up to the Applied cap. It ends a Program only at the Run's deadline, when Coral terminates it, or when a
  reconnect answers that the Run ended. It never reuses an isolate or resumes a Program.

## The Run Ledger and its writers

What stands from ADR 0018: the Run row's head is the Run Ledger's head, and every chunk that writes the ledger is
predicated on the Run's claim and the head it was built on. The Run Output Budget is exact. The Policy Enforcement Point
is one held transaction per batch of ready Invocations, merged into the next chunk, reading authority facts under shared
locks. The Fan-out Limit bounds one Run's dispatches in flight, and admission stays eager. A fenced writer acts on its
commit's evidence: a claim mismatch is definitive, a head mismatch under a matching claim means another writer landed
first, and no answer means reread. Readers never read a loop's memory. One pool, no reserved capacity.

What changes: a nonterminal Run has three writers, not one. The loop that holds the Run's stream commits the Program's
requests, its deadline and its parked waits as transient work of the open stream. The Coral Instance that receives an
outside request, a decision on one of the Run's Approval Requests or a cancellation, commits it directly. The sweeper
writes what no stream decided in time. Every one of them writes under the head, so the first commit wins at every step:
requests are keyed by their number, an Invocation's steps by its state, a decision by the thing it decides. A loop that
loses a head race rereads the row and the watermark and drops the requests at or below it before it retries, so a
request another Coral Instance was still committing cannot land twice. Every chunk commit stamps the Run row with its
time, so a reader can show how long a Run has been silent.

## Reconnect

A started Run survives the loss of its link and of its Coral Instance. The Program never stops. The Run Executor redials
Coral's one address and opens the Run's stream again on whichever Coral Instance it lands on; that Coral Instance reads
the row, answers the highest request number committed, or that the Run ended, and the Run Executor resends everything
above it, in order. A repeat carries the same number and lands once; an Emission or a Log now has an identity.

- **What a dead Coral Instance loses: the calls in flight on it.** The reconnecting Coral Instance settles each
  `dispatching` Invocation that has no result at once, with a compare-and-set on the Invocation's state; a result that
  lands later fails its predicate and is dropped. The Invocation ends `indeterminate`, and the Program gets a
  `ToolError` with code `upstream_incomplete`: the state every tool can already produce once its request was sent. The
  Run goes on. No list of live Coral Instances, no instance lease, no heartbeat. A Private or Shared Tool's body still
  runs on the Run Executor, so its `dispatching` Invocation stays, unless its `Complete` committed and its end was lost,
  or its retained Tool can no longer be rebuilt: then it ends `indeterminate` too.
- **The answers the Run Executor may not have.** A reopen's `Open` names each request that waits on its answer. Coral
  answers again each one the watermark covers whose row records its end; one still open answers when it ends; one that
  left no row, refused before admission, gets `invocation_not_admitted`, since it did not run. A reopen sends `Started`
  again after `Committed`. The Run Executor ignores an answer it has.
- **The loop is rebuilt from the ledger.** A `pending` Invocation re-enters its wait or the enforcement queue from its
  rows; the Fan-out slots are the count of `dispatching` Invocations; the output total is the committed total with the
  resent requests applied on top. The reconnect's write records the new holder.
- **The Shutdown Drain finishes dispatches, not Runs.** At its start the Coral Instance reports not ready, answers no
  ask and accepts no new stream. Each pull stream ends cleanly once its compiles in flight are answered or due, and its
  Run Executor redials elsewhere. The Coral Instance keeps each open Run stream, dispatching no call the Program makes
  after the drain starts, until it holds no pull stream and that Run has no dispatch in flight on it, then ends its
  side of the stream cleanly; the Run Executor reopens it at once and the Run goes on elsewhere. A loop that moved its
  stream records no request that reaches it afterwards, so the Run Executor resends it above the watermark, and a call
  still on its way to admission runs where the stream reopens. The drain also finishes the requests in flight on the
  Coral Instance's other listeners, and it ends when nothing is in flight. One length limits all of it
  ([ADR 0043](0043-an-operator-composes-coral-from-instance-roles-and-upgrades-it-one-process-at-a-time.md)): at that
  length the Coral Instance closes the rest, and the calls in flight of those Runs end `indeterminate`. A local child
  dials only its parent, so its streams cannot move: the drain keeps dispatching for them, and at its length their Runs
  end Interrupted. A Run on a dialed Run Executor is never interrupted by the drain, and a rolling deploy loses none of
  them.
- **The word is reconnect.** A Run Executor reconnects a Run, and the Run's stream moves. Coral never resumes a Run: no
  Program is recreated and no isolate is snapshotted.

## The clock, the leases and the sweeper

- **The clock decides only inside a fenced write, from two places.** The loop that holds a Run's stream keeps the Run
  deadline timer, each Approval Request's deadline and the periodic precheck of parked waits, as transient work rebuilt
  from the rows at a reconnect. One sweeper covers every Run with no stream and backs up a hung loop. Both compare a
  recorded deadline with their own clock and write under the Run's head, so a late request and a passed deadline keep
  the order the head gives them. The Run Executor's own end at the deadline reaches Coral as a Finish, recorded by the
  same rule. Readers show the recorded state beside the deadline, never a state derived from `now`.
- **A termination is written first.** Whoever decides it writes the terminal chunk in one transaction that ends the
  Run's open Invocations, so that the ended Run no longer holds its Run Executor; the loop relays Terminate after. No dispatch executes after that write:
  the enforcement point's predicates need the Invocation `pending` and the Run `running`, a result that lands on an
  ended Invocation is dropped, and every later request is answered that the Run ended. A dispatch already sent is not
  aborted upstream. There is no grace period.
- **An approval counts if it was decided before its deadline.** The enforcement point compares two recorded times and
  reads no clock; the Run's own deadline bounds the dispatch. The loop's timer, or the sweeper, writes `expired` for an
  Approval Request whose deadline passed undecided. A connection request's expiry is unchanged: Account-owned, recorded
  by a holder when it reads it.
- **A lease per Run Executor.** A row per Run Executor records its id, its kind and its lease. The kind is derived from
  its credential, a stdin token making a local one. The Run row records which Run Executor holds the Run; liveness is
  the Run Executor's row, and there is no lease per Run.
- **The sweep interrupts a lapsed Run Executor's started Runs**, each under the Run's head and a predicate that the lease
  is still the value it read, so a Run Executor that reopened its pull stream in between fails every one of those
  writes. Its unstarted Runs go back to waiting. A Run Executor that reopens later hears on each Run stream that the Run
  ended, and terminates the Program. The sweeper deletes a lapsed row that holds no Run. The Coral Instance that started
  a local child and sees it exit runs the same write for that child's Runs at once.
- **One sweeper at a time, elected by a lease row.** Every Coral Instance that has the core role
  ([ADR 0043](0043-an-operator-composes-coral-from-instance-roles-and-upgrades-it-one-process-at-a-time.md)) tries the
  row on a period; the one whose update lands sweeps that pass and renews on each pass, and another takes over when it
  dies. The first pass runs at boot before the core role's listeners bind. Each pass, bounded, oldest first: `running`
  Runs past their deadline, `pending` Approval Requests past theirs, taken Runs that never started, Run Executors past
  their lease. On SQLite the boot pass ends the Runs that local children held, since the one Coral Instance is their
  parent.

## Outside requests and the Run's head

- **Whoever receives an outside request commits it.** A decision on an Approval Request or a cancellation is written
  by the Coral Instance that receives it, under the Run's head, and is Recorded at that commit. It compares no clock:
  a decision is recorded as made, and a cancellation ends the Run canceled. There is no Run Inbox.
- **The head tells the loop.** Every commit on a Run moves its head, so an outside writer adds nothing to its commit.
  Each loop publishes the head it last wrote, and whether a chunk of its own is in flight.
- **One reader per Coral Instance.** It subscribes once to the content-free change signal and, on each ring, with a read
  gap and a backstop, reads the head and state of every Run whose loop is registered on this Coral Instance, in one
  statement per batch of Runs. It wakes each loop whose Run ended or moved past what that loop wrote, counting the loop's chunk in flight;
  a loop that stopped, or ends its Run itself, takes no wake-up.
  A writer on the same Coral Instance wakes the reader at once. It relays each ring to the loops parked on a connection
  request. The per-Run loops never subscribe to the signal.
- **What the loop does on a wake.** It reads the Run row. If the head is what it last wrote, nothing happened. If the row
  is terminal, it sends Terminate. Otherwise it rereads the Approval Requests it holds parked waits for, matched by
  their Invocation: an approved one moves its Invocation to the enforcement queue; a declined one has its Invocation
  already ended, and the waiter reports it to the Program. When another write moves the head under a chunk the loop is
  committing, the loop rebuilds that chunk on the new head and rereads those Approval Requests then too. The head is durable, so no outside
  write goes unseen.
- **The compile relay keeps the content-free signal**, one subscription per Coral Instance.
- **The take loop follows the queue signal**, one subscription per Coral Instance. It is a named signal in `coral-db`: a
  commit that rings it by name wakes its subscribers, and other commits do not. Like the content-free signal, it also
  wakes them when an outage of the notification connection begins and at the resync after it. A write that makes a Run
  wait rings it: an acceptance, and a put-back of a take that never started. A release before the queue signal rings
  nothing, so during a rolling upgrade a newer loop takes that release's Runs at its backstop. Every observable commit
  rings the content-free signal, so on it a take loop wakes on every Coral Instance for commits that make no Run wait,
  and needs a period between passes to bound its reads. A named signal carries its name and nothing else. No table
  name, row identity or payload crosses either signal.

## Compiling

Each Run Executor keeps one warm Program Compiler, warmed before it says hello, with the compiler's existing limits. A
compile travels down the pull stream and its answer comes back on it; it goes to the pull stream with the most compile
room on the Coral Instance that needs it. A Coral Instance that holds an open pull stream, one it has not closed for
the connection's age, the drain or shutdown, waits for its own compile room, and borrows no idle compiler from another
Coral Instance. A retiring Run Executor's stream counts as closed here, though it stays open
for its Runs. A unit frees when a compile answers or its pull stream
ends. A Coral Instance that holds no open pull stream writes the call to a relay row that any Coral Instance that has
the core role and compile room picks up, serves and answers through the database. A Coral Instance whose callers wait
for compile room holds a place in that line for each relay row waiting, up to 64, so the rows wait in order with its
own callers; a row past the 64 takes a place as one frees. Coral Instances keep talking only through the database.
A compile that no Run Executor can serve yet waits for one: no Run Executor linked is a state every rollout passes
through. The compile's own time limit runs once a Run Executor serves it; a compile that waits past a bound fails as a
missing compiler fails today, and Runs already accepted wait. Only no Run Executor linked, or every compiler busy for
the bound, reaches it: on a Coral Instance that holds a pull stream, every compiler of its own pull streams. A full set
of Runs never does. With
local children on and below their limit, a compile with no child running starts one and waits for it. A compile carries no authority, and a Run Executor cannot call Coral back
during one. The compiler has its Run Executor's release, so a global takes three release steps. A compile carries the
names of the Workspace's Built-in Tools as admission reads them, and the compiled Program adds exactly those to
`coral` (ADR 0034). A Run calls the Built-in Tools it was admitted with, and a new Built-in Tool needs no release
steps: one this release cannot perform fails as `tool_unavailable` when called.

## Resources

The V8 heap limit per Run stays the graceful end: only that Run fails, with the memory-limit failure. An OS memory limit
ends the whole Run Executor; the sweep interrupts its started Runs once its lease lapses and puts its unstarted Runs
back. The **Run CPU Budget** counts CPU time on the Run's own thread. It defaults to the Run's time limit, from its start
to its deadline, so it ends a Run only when an operator sets a lower one. A Run over it fails with its own CPU-limit
failure, and the Run Executor's other Runs go on. The budget needs no `unsafe` code, which the workspace forbids.
Windows has no safe call for a thread's CPU clock, so Coral refuses a lower budget there. A compile runs outside any
budget, with its own time limit.

## Authority

Coral admits a Run Executor by its credential, never by the network it dials from. A link that crosses a network is
private only as far as that network is. A Run Executor has the authority of the Runs it holds, and nothing more.

- One operator-held token, named in config by the environment variable that holds it, two during a rotation; Coral
  checks a verifier in a set. A local child presents a token Coral wrote to its stdin at start, valid while the child
  runs. Every Run Executor is the same to Coral; its id is self-declared and for operators only.
- Coral checks each request as it does for an in-process Program: the Principal's authority and policy on each
  Invocation, then approvals, the Policy Enforcement Point, the Run Output Budget and the Log limits. It takes no
  identity from a Run Executor, and no message carries a Workspace, Principal, Task, account or credential. A compiled
  package gains no authority.
- A credential Coral stops accepting refuses new dials; open connections last to their age, open Run streams finish,
  and the Run Executor retires.
- What a Run Executor reports about itself only steers what it is given. Source locations are for display only.
- Coral refuses to boot when the Run Executor listener is bound off loopback with no credential configured, or when
  local children are off with none, since nothing could be admitted. A Run Executor opens a health-only listener on
  request, and no port otherwise.
- The link is operator infrastructure, like the database URL, so it does not go through `coral-outbound`.

## Versions

One protocol level, an integer in the `coral` source, covers the messages and the Program Runtime Surface. A release
that changes either raises it by exactly one. Each side accepts a peer whose level equals its own or differs by one,
checked on every stream open. No code asks for the peer's level, so any Run can go to any Run Executor, and Run
Executors roll apart from Coral.

- **Two steps for a message or field**: one release teaches both sides to read it, and the next starts to send it. A
  removal goes in reverse. A field whose absence means what an older peer already does takes one step.
- **Three steps for a global**, because the compiler has its Run Executor's release: the compiler accepts Programs that
  use a new global two releases after the Run Executor gains it, and stops two releases before the Run Executor drops
  it. Only a removed global matters, and the Run then fails as a Program that uses a missing global.
- The rule applies from the release in which Coral accepts dial-ins from Run Executors it did not start, the first
  after v1.10.0. Before it, every Run Executor is a child of the same binary. A message or field added in that
  release takes one step, because no earlier Coral serves a Run stream to a Run Executor that it did not start;
  OutputRejected took one. A Run Executor from v1.8.0 also reports level 1 but has no Run stream, so it cannot execute
  a Run. An operator runs no Run Executor older than v1.9.0 beside a later Coral.
- `scripts/check-protocol-level.sh`, in `make rust-checks`, compares the messages, as Buf builds them, and the
  globals' allow-list with the newest release's, and fails unless a change raised the level by exactly one.

## The seams

- **The Run stream is Coral's seam.** The loop that serves a Run stream takes the gRPC stream from a Run Executor;
  a test drives it with a scripted stream, or with a Run Executor in its own process. On the Run Executor's side, Coral's existing Program
  engine and host interfaces stay: the Run Executor runs V8 behind them, and its host adapter sends the requests.
- **The compiler client** has one interface and two adapters, in process for tests and over the pull stream in
  production. Program Admission and Saved Function save share it.
- **The local child supervisor** starts children when work waits and no pull stream has room, and retires idle ones. It
  is the only code that knows a Run Executor's process.

## A remote runtime

Proven on paper for Cloudflare's Worker Loader, and not built. A runtime that cannot accept a gRPC stream sits behind a
bridge: a Run Executor in its own container that dials Coral, compiles, maps source locations, keeps its room as a
count, and runs each Run's isolate on the runtime. Its messages to the runtime are private to it, and its release
carries both sides. [Prove a remote Run Executor on paper](https://github.com/withcoral/coral/issues/2640) lists the
checks to run before a bridge is built.

- A bridge settles Emit and Log as every Run Executor does, within the Applied cap.
- For each Run, the lower of Coral's limit and the runtime's wins, except that a runtime that cannot apply a lower limit
  keeps its own. CPU and memory fail as on any Run Executor, and a Run cut at the runtime's maximum Run duration records
  Interrupted. Coral logs the limits a bridge reports, with a warning when one is below its own.
- A bridge says it loaded a Run after the runtime has loaded the package. A deploy or update of the runtime ends its
  Runs in flight as Interrupted.
- An allow-list test names every global of the Program Runtime Surface, and runs against each kind of Run Executor. On
  Workers, `Date.now()` does not advance while code runs, and no harness changes that.

## Telemetry

A Run Executor exports its own telemetry over OTLP, as Coral does, when an endpoint is set. It reads the standard
OpenTelemetry variables at its start. Coral writes them, from its own settings, into a local child's environment. A Run
Executor carries the service name of any `coral` process, its parent's for a local child, and its id as its instance
id. It installs what Coral installs: the same export filter and allowlist, the same counted queues, and no log on
stderr. With no endpoint it records and logs nothing.
[Trace a Run Executor's work and export its telemetry](https://github.com/withcoral/coral/issues/2705) holds the names
and the options not chosen.

- **A Run's trace is Coral's.** A Run Executor opens no span. Its log events about a Run carry the trace context from
  the Run's package, so a backend shows them on the Run's trace. A Program opens no span, and its logs stay Run Events.
- **Coral traces the wait.** The Coral Instance that commits a Run's start records, from the Run row, a span from the
  acceptance to the take, a span from the take to the start, and the whole wait in a histogram.
- **A compile has one span, Coral's.** It runs from the compile's start to its answer, and names the Run Executor that
  served it, whether it was relayed, and the outcome. The Run Executor's compiler metrics give the split between its
  queue and its work.
- **Coral reads the queue from the database.** Every Coral Instance reads the Runs waiting, the oldest wait and the
  Runs held on a period, and reports the same values. A backend takes their maximum, not their sum.
- **Each side reports what it holds.** A Coral Instance reports the Run Executors whose pull stream it holds, by kind.
  A Run Executor reports its free room and its maximum. No metric attribute names a Run Executor's id: only a Run
  Executor's own telemetry carries it, as its instance id.
- **Coral counts** the put-backs, the reconnects and the relayed compiles. A rejected output stays counted in Coral,
  from OutputRejected.
- **Logs.** Coral logs each refused dial with its reason. A Run Executor logs once when its link goes down and once
  when it comes back, not at each retry.

## The contract every slice keeps

1. Events are prefix-complete per Run: once a sequence is visible, every lower one is committed. Gapless numbering is
   not required.
2. The Run Output Budget is exact. A Run never exceeds it by a byte.
3. Dispatch starts only after one authoritative enforcement check against current authority, policy, account and
   approval facts. An approval counts if it was decided before its deadline. A revocation that commits first always
   wins; a change committed after the recorded dispatch start does not stop that dispatch. A cached decision never
   authorizes.
4. No Event after `run.ended`. While the Run is nonterminal, its Run-scoped rows are written only by the loop that
   holds its stream, the Coral Instance that receives an outside request for it, and the sweeper, each under the head.
5. Every commit that writes the Run Ledger is predicated on the claim and the head. Never the clock.
6. An Approval binds one exact Invocation; approvals stay independent decisions. The first durable decision wins.
7. The code is identical on SQLite and Postgres; backend-specific idioms live in `coral-db`.
8. Nothing here assumes one process: the fence is in the write predicate, and a Run is found by its row.

## Consequences

- **A Run starts a little later.** The take, the package and two round trips sit between acceptance and admission. The
  proof measured the gap at a fifth of the Run's time under the heaviest concurrent cell, and parity everywhere else.
- **A Run can wait for room without end**, and its deadline does not run while it waits. An MCP client's Run timeout
  counts from the Run's start.
- **When no Run Executor is linked, a new Program waits for one**, and its caller's `start` waits with it, up to a
  bound. Reef, sign-in and every other MCP tool keep working, and Runs already accepted wait.
- **When every Run Executor is full, a new Program compiles, and its Run is accepted and waits like any other.** Its
  compile runs beside the full set of Runs and shares their CPU.
- **A Coral Instance compiles only on its own pull streams while it holds one.** When one Coral Instance receives most
  of the new Programs, its compiles wait in line while Run Executors linked to another Coral Instance sit idle. The
  wait costs the database nothing; the relay writes rows for each compile.
- **A dead Coral Instance loses only the calls in flight on it.** The Program sees `upstream_incomplete` for each; the
  Applied cap bounds what the Run Executor holds for a resend.
- **A lost Run Executor ends every Run it started**, within a lease and a sweep period, and its unstarted Runs wait for
  another. Its room bounds how many.
- **An outside request is Recorded at the receiver's commit.** No requester hears "not yet recorded".
- **Freshness is not bounded.** A reader of Recorded state can trail a flooding Program by what the database can
  write, in order and never wrong.
- **Request work shares the pool with Run Ledger work.** Reconsider reserved permits if the sign-in or readiness probes
  exceed their budgets while every Run transaction is short.
- **Migrations are expand-only across one release**, because a new process migrates at boot while the old one still
  serves. ADR 0024's rename of Operations to Provider Tools and ADR 0032's single stored credential contract are the
  exceptions: each release needs a stop-then-start upgrade.
- **A local child shares Coral's OS user and, in one container, its memory limit.** Children are on by default and
  bounded by a count, so a container sized for Coral alone can be killed for memory with its children's Runs; the
  guides size Coral's container for Coral and the children's heaps. To scale or to isolate access, the guides run Run
  Executors in their own container on Docker Compose and Kubernetes, with the children turned off and a stop timeout
  as long as the longest Run.
- **The same Program can pass on one Run Executor and fail on another** whose limits are lower.
- **On Windows, an operator cannot lower the Run CPU Budget.**

## Rejected

- **A Run Owner built for pull.** It would pay the take, the package and the start mark too, and keep one Coral
  Instance as the only writer of a Run whose Program lives elsewhere. ADR 0018 rejected optimistic appends because they
  "degrade to one winner per round trip under the burst"; the proof raced a per-Run loop and an independent committer
  on every decision and stayed within the parity rule on every cell.
- **Coral opening the links**, to a configured address or a local child's port. A Run Executor behind NAT, a customer's
  machine and a hosted fleet are all reachable only if the Run Executor dials.
- **Polling, or a held request kept only so work can be pushed.** The room report is the ask; a Run Executor with no
  room sends nothing, and the take loop reads Coral's own database on a period.
- **A take loop on the content-free signal, at most one pass per short period.** The period bounds the reads, but each
  Run waits up to that period for its take. At 50 ms a Run waited about 30 ms, and the p95 of Runs at 50 to 100 Runs/s
  rose 1.4 to 1.6 times ([A Run waits about 30 ms for a take pass](https://github.com/withcoral/coral/issues/3496)
  measured both). **An in-process wake at an acceptance, beside that period,** ends the wait only on the Coral Instance
  that accepted the Run. A Run accepted on another one still waits up to the period.
- **Room as a grant Coral spends and the Run Executor refills.** A count can drift by one unit for a moment and needs
  no arithmetic on both sides.
- **A message of its own for a retire.** An older peer refuses a message it cannot read, but reads a report without
  the retire as it did before ([#3455](https://github.com/withcoral/coral/issues/3455)).
- **The Run Inbox, forwarding to the owner's instance, or a message broker.** With no owner, whoever receives an outside
  request commits it, and the Run's head tells the loop.
- **A wake row per Run, raised with each outside commit.** It adds a table, and a write to every outside commit, for a
  hint the head already carries.
- **Every loop rereading its Run row on the content-free signal**, and **a signal that names the Run**: one costs a
  statement per held Run per gap, the other carries a row identity across the boundary the content-free signal keeps.
  The one reader per Coral Instance reads every held Run's head in one statement per batch of Runs instead.
- **A Postgres advisory lock to elect the sweeper.** A holder whose node vanishes keeps the lock until Postgres notices
  the dead peer; the lease row's bound is Coral's own.
- **A reconnect window of the Run Executor's own**, or ending a Program because a lease lapsed. The Run's deadline is
  the one bound.
- **A new claim at reconnect as a fence.** It would drop every result the old Coral Instance was about to commit.
- **A code of its own for the lost answer.** `upstream_incomplete` is the state every tool already has.
- **Telemetry sent to Coral on the link**, as numbers added to a Run Executor's messages or as OTLP batches that Coral
  relays. A Run Executor exports its own telemetry directly instead, and nothing about it travels on the link. Numbers
  on the link would change the link for each new one, and a relay would make Coral export content it did not name.
- **Spans opened by a Run Executor.** Coral's spans already cover the load and the Program to within one message, and
  the Run Executor's metrics carry the rest.
- **Mutual TLS or a credential per Run Executor now.** One operator-held token admits the first epic's Run Executors; a
  credential per Run Executor waits for a hosted fleet.
- **The same build on both sides of a link.** A rolling update would split capacity by build.
- **Measuring memory to place Runs.** A count is simpler, and the guides size memory for it.
- **Local children without a limit.** A child shares Coral's container limit, and an orchestrator's out-of-memory kill
  takes Coral with it.
- **Local children off by default on a server.** An installation that upgrades would run no Program until the operator
  configured a Run Executor, and the guides would carry a step every install must take.
- **Not ready without a Run Executor.** An outage would also take down Reef, sign-in and MCP.
- **The compiler in the Coral process, or in its own container beside each Coral Instance.** The Coral process starts
  no V8 isolate, and a compiler container would add a service to every guide.
- **Snapshotting a parked isolate to resume it elsewhere.** Coral never resumes a Run.
