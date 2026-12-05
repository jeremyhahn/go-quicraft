# P2P control plane: go-quicraft

> **Status: PROPOSED** · Scope: go-quicraft's part of the P2P control plane:
> the proposed `fault-model` and `formal-model` rows, built on the shipped
> `compatibility` and `membership-changes` rows · Last verified: 2026-12-04
> This page is design only. No SPEC.md row exists for `fault-model` or
> `formal-model` yet; the rows are added in a separate change.

The P2P control plane runs go-qrdb cells whose operators are assumed hostile
to availability: an operator may stop a node, wipe it, restore an old copy of
its disk or starve it of resources. go-quicraft is the consensus engine under
every cell, so it has to say which of those faults it survives, which it only
detects, and why the membership protocol stays safe through them. Two proposed
rows carry that:

- **`fault-model`**: the stated fault model of a go-quicraft group, disk
  rollback included, and the behaviour the library guarantees under each fault.
- **`formal-model`**: a formal model of membership change, checked, that states
  the safety properties the `membership-changes` row relies on.

Both build on the shipped `compatibility` row (from v1.0.0 a build accepts the
current and the previous wire version) and the shipped `membership-changes`
row (one change at a time, applied on commit, members bound to a node
identity).

## Ownership

The P2P control plane is built bottom-up across seven repositories: go-frost,
go-quicraft, go-qrdb, go-xkms, go-quicbaas, trusted-firmware,
go-trusted-platform. Each owns its own share and documents it in its own
repository.

### What go-quicraft owns

| Piece | What it means here | Where it lives today |
|---|---|---|
| The fault model (`fault-model`, proposed) | The list of faults a group is built to tolerate, the ones it detects and refuses, and the ones out of scope, each with the guarantee that holds | partly stated across `log-storage`, `durable-by-default` and `raft-consensus`; never in one place |
| Disk rollback detection (part of `fault-model`) | A replica that restarts on an older, internally consistent copy of its data directory notices, and refuses to vote or acknowledge until it is safe | not provided: WAL recovery proves a directory is internally consistent, not that it is the newest one the replica wrote |
| The membership-change model (`formal-model`, proposed) | A formal model of one-at-a-time change, applied on commit, with the `configChangeIndex` replay guard, witnesses in the voting set, identity binding and replica retirement; the properties it proves; the check that runs it | not provided |
| Membership changes (`membership-changes`, shipped) | the protocol the model describes | `pkg/membership.go`, `pkg/internal/raft`, `pkg/proto` |
| The wire window (`compatibility`, shipped) | `{current, previous}` wire versions from v1.0.0, so a cell upgrades one node at a time | `proto.WireVersion`, `PreviousWireVersion` |

The guarantee go-quicraft states is about safety: no two leaders in one term,
and no acknowledged write lost, for any sequence of the faults the model lists.
It does not promise availability under a hostile operator; how much
availability a cell keeps is an open question below.

### What go-quicraft does not own

| Concern | Owner |
|---|---|
| Peer discovery, cluster formation, the member map handed to `StartShard` | go-qrdb |
| Shamir custody, the unseal ceremony, recovery and rekey | go-qrdb |
| Records, tenants and their isolation; the cell itself | go-qrdb |
| Hardware and cloud sealing strategies | go-xkms |
| Re-exporting the control-plane surface to the layers above | go-quicbaas |
| Consuming the control plane as a product | go-trusted-platform |
| go-frost's and trusted-firmware's shares | stated in their own repositories; not described here |
| Certificate issuance and rotation behind the node identity | not this library: identity is a pin over a certificate someone else issued |

go-quicraft is embedded by go-qrdb only. Every layer above go-qrdb reaches the
fault model and the membership guarantees through go-qrdb's SDK, never by
importing go-quicraft.

## The seam on both sides

Each row below is provided here and reaches the top of the stack through two
SDK edges: go-qrdb embeds go-quicraft and re-exports it, go-quicbaas re-exports
go-qrdb's surface, and go-trusted-platform consumes it. The rows in the other
repositories do not exist yet; where their names are not known the table says
so rather than inventing them.

### `fault-model` (new)

| Side | Row | What crosses the seam |
|---|---|---|
| Provider (go-quicraft) | `fault-model` | the fault table; a typed refusal when a replica detects that its data directory was rolled back; the detection state in the value `Host.HealthCheck()` returns |
| Embedder (go-qrdb) | to be named in Pass 2 | the refusal and health state, re-exported under go-qrdb's SDK; what a cell does with a rolled-back node (repair from peers or wipe and rejoin) |
| Re-export (go-quicbaas) | to be named in Pass 2 | the same, re-exported |
| Consumer (go-trusted-platform) | to be named in Pass 2 | the stated fault model, quoted as a product guarantee; the operator signal for a rolled-back node |

### `formal-model` (new)

| Side | Row | What crosses the seam |
|---|---|---|
| Provider (go-quicraft) | `formal-model` | the model, the properties it states, and the check that runs it; no runtime surface |
| Embedder (go-qrdb) | to be named in Pass 2 | the properties go-qrdb relies on when it forms a cell and changes its members (one change at a time, each change named by the configuration index it follows) |
| Re-export (go-quicbaas) | to be named in Pass 2 | none expected beyond citing the provider row; to be confirmed in Pass 2 |
| Consumer (go-trusted-platform) | to be named in Pass 2 | the properties, quoted as a product guarantee |

### `compatibility` (shipped; change only if rollback detection persists new state)

| Side | Row | What crosses the seam |
|---|---|---|
| Provider (go-quicraft) | `compatibility` | unchanged policy: `{current, previous}` wire versions from v1.0.0. If rollback detection adds persisted state, that state gets its own discriminator under this row's rules |
| Embedder (go-qrdb) | to be named in Pass 2 | the upgrade order for a cell, one node at a time inside the wire window |
| Re-export (go-quicbaas) | to be named in Pass 2 | the same, re-exported |
| Consumer (go-trusted-platform) | to be named in Pass 2 | the supported upgrade path |

### `membership-changes` (shipped; no change proposed)

| Side | Row | What crosses the seam |
|---|---|---|
| Provider (go-quicraft) | `membership-changes` | unchanged: the `RequestAdd*WithIdentity` requests, `RequestRemoveNode`, `*StaleConfigChangeError`, `*ReplicaRetiredError`. A change is proposed only if `formal-model` finds a defect |
| Embedder (go-qrdb) | to be named in Pass 2 | discovery, quorum checks and the member map handed to `StartShard`, all go-qrdb's |
| Re-export (go-quicbaas) | to be named in Pass 2 | the same, re-exported |
| Consumer (go-trusted-platform) | to be named in Pass 2 | adding and removing cell members as a product operation |

## Rejected alternatives

### Rejected: a BFT protocol

Consensus stays Raft. A Byzantine fault tolerant protocol would need `3f + 1`
members to tolerate `f` faulty ones instead of `2f + 1`, a signature or MAC on
every vote and every replicated entry, and a second consensus engine beside the
one go-qrdb embeds, which the SPEC's one-engine-per-deployment boundary
forbids. The fault it buys tolerance for, a member that runs modified code and
lies in protocol messages, is not the fault this page plans for: operators are
assumed hostile to availability, and what an operator can do to availability
(stop, wipe, restore an old disk, starve) is a crash, an omission or a
rollback, each of which Raft plus rollback detection covers without a new
protocol. Members are already authenticated by mutual TLS and bound to a
committed node identity (`membership-changes`), so a stranger cannot join or
speak for a member.

### Rejected: joint consensus

Membership change stays one change at a time, and the formal model covers that
protocol only. Joint consensus was already rejected: it needs two quorums live
at once, a second configuration in flight and a state machine with more states
to get wrong, while one-at-a-time reaches the same configurations by
composition at the cost of more round trips on a rare operation. Sources:
[SPEC.md](../SPEC.md) (Boundaries, "Never (decided, not planned): joint
consensus") and
[membership-changes/architecture.md](../membership-changes/architecture.md#rejected-joint-consensus).

### Rejected: trusting the disk without rollback detection

Raft's safety rests on two pieces of persisted state never going backwards: a
replica's term and vote, and the entries it acknowledged. A vote reply is held
until the vote is durable because "sending a vote response before the vote is
durable is how a crash produces two leaders in one term"
([raft-consensus/architecture.md](../raft-consensus/architecture.md)). A data
directory restored from an older copy has the same effect after the fact: the
replica forgets a vote it gave and can vote again in that term, and forgets
entries it acknowledged, so a committed entry can lose its majority. WAL
recovery does not catch this. It separates an interrupted write from damage to
acknowledged data (`ErrAcknowledgedDataLost`) and stops on an fsync failure
(`ErrDBPoisoned`), but an older copy that was itself written cleanly passes
every check it makes ([log-storage/architecture.md](../log-storage/architecture.md)).
With operators able to restore old disks, trusting the disk is trusting the
operator, which this page does not.

### Rejected: testing in place of a formal model

The `clusterproof-harness` and the `testing` row's fault injectors and
linearizability checks sample executions; they cannot show that a property
holds for every interleaving of membership changes, crashes and rollbacks. The
model is what states the property for all of them; the tests stay, and check
that the code matches the model.

## Prerequisites

Every prerequisite is a shipped row of [SPEC.md](../SPEC.md), by its exact name.

| Row | Why the new rows need it |
|---|---|
| `membership-changes` | the protocol `formal-model` describes: one change at a time, applied on commit, the `configChangeIndex` replay guard, witnesses in the voting set, identity binding, replica retirement |
| `compatibility` | the `{current, previous}` wire window from v1.0.0 that lets a cell upgrade one node at a time; the discriminator rules any new persisted state follows |
| `raft-consensus` | election, replication and ReadIndex, whose safety the fault model states; the ordered vote reply that rollback detection extends across restarts |
| `lease-read` | a lease is only safe while no member can vote twice in a term, so the fault model states what rollback does to it |
| `log-storage` | the WAL recovery checks the fault model cites for torn writes, damaged acknowledged data and fsync failure; the retired-replica registry |
| `durable-by-default` | a write is acknowledged only after a quorum fsynced it, the base the "no acknowledged write lost" guarantee stands on |
| `snapshots` | membership travels inside snapshots, so the model covers a configuration installed from one |
| `quic-transport` | mutual TLS and the node identity a member is authenticated by |
| `multi-group-host` | `StartShard` from an explicit member map, and `Host.HealthCheck()`, where a detected rollback is reported |
| `clusterproof-harness` | the crash-and-restart harness that checks the code against the fault model |
| `testing` | the fault injectors and linearizability checks the fault model's tests extend |

## Non-goals

- **No Byzantine tolerance.** A member that runs modified code and lies in
  protocol messages is outside the fault model; consensus is Raft only.
- **No availability promise against a hostile operator.** The guarantees are
  safety guarantees. An operator who controls a majority of a cell's members can
  stop it; the fault model states that, it does not prevent it.
- **No joint consensus**, and so no multi-member change in one step.
- **No peer discovery, cluster formation or automatic membership.** Those stay
  go-qrdb's; nothing here adds or evicts a member on its own.
- **No repair policy for a rolled-back node.** go-quicraft detects and refuses;
  whether the cell repairs the node from peers or wipes it and rejoins it is
  the embedder's decision.
- **No model of the whole library.** `formal-model` covers membership change
  and the election and commit rules it depends on, not the WAL layout, the
  transport or the worker pipeline.
- **No runtime surface for `formal-model`.** It is a design artifact and a
  check, not code an embedder calls.
- **No SPEC.md change in this page.** The `fault-model` and `formal-model` rows
  are written in a separate change.

## Open questions for the owner

Each of these is a decision the repository does not settle. None is answered
here.

1. **The rollback-detection anchor.** What does a replica compare its data
   directory against to know it is the newest copy: a monotonic counter in
   hardware below go-quicraft, a value its peers hold for it (a quorum read of
   its own last term, vote and acknowledged index on restart), a value the
   embedder supplies at `StartShard`, or a combination?
2. **Behaviour on detection.** Does a replica that detects a rollback refuse to
   start, start as a non-voting member until it has caught up past the term it
   may have voted in, or retire its replica ID as `RemoveData` does today?
3. **A rollback the anchor cannot see.** If the anchor itself can be rolled
   back with the disk (for example a value kept on the same disk), is the fault
   model allowed to say "detected only when at least one peer remembers", and
   how many replicas of one cell may be rolled back at once before the
   guarantee no longer holds?
4. **The model checker and notation for `formal-model`.** Which notation and
   checker, and does the check run in CI on every change to the membership
   code, nightly, or by hand at release?
5. **The model's scope.** Does `formal-model` cover only one-at-a-time change
   and the election and commit rules, or also witnesses, observers promoted in
   place, replica retirement, lease reads and leadership transfer?
6. **The availability bound under hostile operators.** What does go-quicraft
   state for availability: nothing beyond "a majority of the voting set,
   witnesses included, must be up and unrolled-back", or a stated bound in
   terms of members per operator?
7. **Persisted state and the wire window.** If rollback detection persists new
   state or adds a message, is it introduced before v1.0.0 under the in-place
   pin, or after v1.0.0 under the `{current, previous}` window?
8. **Row placement.** Are `fault-model` and `formal-model` their own rows with
   their own feature folders, or one row, and does `fault-model` absorb the
   fault statements now spread across `log-storage`, `durable-by-default` and
   `raft-consensus`?
9. **The other repositories' rows.** What are the row names in go-qrdb,
   go-quicbaas and go-trusted-platform for each seam in this page?
