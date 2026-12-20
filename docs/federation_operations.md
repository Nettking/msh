# Federation operations

Status: **current operator/administrator guide**
Reviewed: **2026-08-12**

This guide covers the user-facing Federation actions that intentionally mutate trusted distributed state: pairing, device naming, current-leader failover semantics, benchmark/contribution requests, provider review, software updates, recorder control, and Federation-visible JSONL.

Human web permissions and Federation device authority are separate. A browser user must have the relevant human permission, and the FCP device/session must independently satisfy the Federation-side authority check.

## Creator provenance, current leader, and coordinator availability

FCP separates three concepts that older documentation sometimes treated as one:

- **Federation creator** — immutable creation provenance.
- **Current operational leader** — the member holding the current coordinator-authored monotonic leadership term.
- **Authoritative coordinator/relay service** — the service that validates membership and leadership transitions. In the configured replicated deployment, its local database is a materialized view of the committed authority log.

The Federation overview exposes creator, current leader, and leadership term so operators can see which device currently owns leader-only product controls.

### Leader failover

A brief disconnect does not immediately move leadership. If the active leader remains offline beyond the bounded heartbeat/offline timeout and a valid connected successor exists, the coordinator can promote a deterministic successor.

After a valid transition:

- the leadership term increases monotonically;
- the former leader is fenced from current-leader operations;
- the successor receives the reviewed current-leader product controls; and
- an ordinary member cannot self-promote by publishing a lookalike event.

If no connected successor exists, FCP fails closed rather than inventing a leader.

The availability boundary depends on deployment mode:

- **Legacy single coordinator:** without `FCP_REPLICATED_CONTROL_PLANE_CONFIG`, the relay uses the established coordinator service. Operational leader promotion cannot replace an unavailable authoritative coordinator database/relay.
- **Configured replicated authority:** the product relay runs a fixed three-voter control plane with a two-vote commit quorum, authenticated/encrypted peer messages, durable terms, follower catch-up, and quorum-loss fencing. An eligible surviving coordinator can recover the same Federation and materialize its committed authority state. Creator identity remains immutable provenance; recovery does not impersonate the creator or create a replacement Federation.

The Recorder can run the dedicated voter-only process. It persists authenticated authority and private credential-replica messages but never starts an election, opens the product relay, or materializes coordinator state. Its writable state must be outside protected Recorder data. Two available voters are necessary for authority commits; an eligible coordinator is also required for product leadership. Loss of quorum fails closed. This fixed trusted-voter deployment does not provide Byzantine-fault tolerance, dynamic voter membership, or unrestricted availability during partitions.

The replicated runtime and its software regressions are implemented. Exact-candidate physical leader-loss, reconnect, credential, and Recorder-preservation acceptance remains **PENDING** until the separate physical evidence is accepted. A local-socket regression is not physical multi-host evidence.

### Clock prerequisite for storage authority

Trusted v1 storage writes require UTC NTP synchronization on the coordinator
and every storage provider. Keep every participating host within an absolute
**30-second** wall-clock offset of the deployment's trusted NTP source before
enabling storage authority. The bound is derived from the normal **300-second**
storage grant/lease and the existing 60-second renewal margin. If NTP is
unhealthy or the offset is unknown, leave storage write authority disabled.

This is an operator prerequisite, not distributed clock consensus. Providers
also reject future/not-yet-valid and expired grants, but a signed grant cannot
prove the host's absolute NTP offset by itself.

### Human credential authority is separate

In legacy deployments, operational leader transfer does not supply replicated human credentials. In the configured replicated deployment, the current fenced leader can restore the last quorum-certified encrypted snapshot of the human-auth database and password salt. Public Federation events still carry no passwords, password hashes, or salts. Browser session secrets are excluded, so existing sessions may be invalidated. Changes not yet committed in a credential snapshot are not covered by that recovery guarantee; independently verified backups remain necessary. See [Human users, sign-in, and permissions](human-authentication.md) and [Backup and recovery](backup_recovery.md).

## Pair another FCP device

The current Federation leader can generate a signed `FCP1-...` pairing code from the Federation onboarding surface.

The code is:

- signed;
- one-use;
- valid for up to **10 minutes**;
- scoped to the existing Federation/session and relay address; and
- not a persistent credential.

Generate a new code whenever another pairing attempt is needed.

For a normal FCP installation, paste it into the joining device's Federation onboarding flow. For a standalone recorder:

```bash
python start_recorder.py FCP1-...
```

After successful pairing, the joining device persists its stable identity and public-safe reconnect binding. It does not need the pairing code on later starts.

### Reachable address requirement

When another physical machine must connect, the issuing FCP installation must be reachable through a trusted LAN/VPN address rather than only `localhost`. Normal launchers publish both the web interface and Federation relay to loopback only. Use `start-tailscale.cmd`/`start-tailscale.sh`, or deliberately set both `FCP_WEB_BIND` and `FCP_RELAY_BIND` to trusted reachable interfaces before normal startup. Setting only the web bind is not enough because the relay remains loopback-only by default.

Do not expose the Flask workbench, relay, Ollama, or recorder control directly to the public internet.

## Optional Tailscale discovery

If the joining device and an existing FCP device are already signed in to the same Tailscale tailnet, start the joining FCP device with:

```cmd
start-tailscale.cmd
```

or:

```bash
bash start-tailscale.sh
```

FCP uses the local Tailscale client to discover public-safe FCP Federation advertisements from online Tailscale IPv4 peers. It does not request/store a Tailscale API key or auth key.

Discovery proves reachability only. The joining device must still obtain and redeem the normal `FCP1-...` pairing code. See [Tailscale Federation discovery](tailscale_federation_discovery.md).

## Rename Federation devices

Display names make it easier to identify physical machines without changing authority identity.

- Any trusted member can rename **itself** from **Federation -> This device**.
- The **current leader** can rename other current members from **Federation -> Devices**.

Names are bounded public Federation metadata. They must satisfy validation/uniqueness rules and do not replace the stable cryptographic `node_id`, membership, routing, provider authority, storage assignment, or update authority.

## Ask reachable members to benchmark and contribute

The **current Federation leader** can issue one bounded request asking all currently reachable remote members to refresh local capability state, run eligible locally registered benchmarks, and request contribution for locally allowed candidates.

This is a request for an outcome, not remote execution authority. The leader cannot select commands, executable paths, credentials, benchmark code, arbitrary candidate IDs, provider grants, or host configuration.

The boundary is:

1. the human browser user must have `federation.manage` permission;
2. the issuing device must be the current leader for the leadership term in force;
3. only currently reachable remote members are targeted;
4. the request is written through the authenticated Federation event log and expires after 10 minutes;
5. each target verifies the ordered leadership chain and accepts the command only from the leader valid at that revision;
6. the target refreshes its own local read-only capability inspection;
7. only locally registered/runnable benchmark definitions may execute;
8. contribution is requested only for locally eligible candidates; and
9. local contribution/provider policy is re-evaluated before activation.

Capabilities requiring separate approval may remain pending/registering. A leader request cannot bypass those approval or provider-policy gates.

Offline members are not queued for later. Issue another request after they reconnect if you want them included.

## Review pending contributions/providers

A device may request contribution while provider/control-plane authority is not yet active. The candidate then appears as registering/pending rather than silently granting itself authority.

Open:

```text
/provider-federation
```

on the **current Federation leader**.

The leader can create/review the durable enrollment record and explicitly approve, suspend, reject/revoke, or reconcile the candidate through the existing provider-enrollment authority.

Approval and activation remain separate. For example:

- AI approval grants no storage or compute authority;
- compute approval does not allow arbitrary executable code;
- storage approval does not invent a storage primary/replica assignment; and
- recorder control stays on its separate bounded recorder-control path.

## Storage allocation on a contributing device

A device that contributes the storage capability accepts data written by other
Federation members. Two independent bounds decide how much, and a commit must
satisfy both.

**Budget.** The bytes this device offers the Federation. It is reserved on disk
in advance: a reservation file holding the unclaimed remainder is created with
real committed blocks when the budget is set, and shrunk by exactly the size of
each batch immediately before that batch is written. Space this device promised
is therefore held from the moment the promise is made. Nothing else on the host
can take it first, which is the difference between an allocation and a quota --
a quota tells you afterwards that you are out of room.

**Floor.** Free space on the volume that FCP never consumes, whatever the budget
says. Leave it unset and it is derived rather than guessed: the larger of a
share of the volume and a minimum sized to complete one FCP update, keep the
host operating, and absorb a Docker Desktop disk image that grows on demand and
does not shrink when files inside it are deleted. That minimum is the same on
every platform, deliberately -- the authority runs inside the Linux Flask
container even on a Windows host, so it cannot observe which host it is
protecting, and an operating-system check there would read `posix` and pick the
smaller figure on exactly the hosts needing the larger one. An explicitly
configured floor always wins: an operator who has measured their own host
outranks the policy.

The floor is a backstop, not a complete guarantee. Measured from inside a
container, free space is the container's view of its filesystem; on Docker
Desktop that is the VM's disk image, which can report room while the host drive
underneath is nearly full. The check that sees the real drive is the update
agents' disk preflight, which runs on the host.

Both are local configuration. A peer never sets, sees, or influences either one:
what a device can safely hold is a property of its own disk.

| Setting | Default | Meaning |
| --- | --- | --- |
| `storage_budget_bytes` | unset | Bytes offered to the Federation, reserved in advance. Unset leaves the device bounded by the floor alone. |
| Host environment | `FCP_FEDERATION_STORAGE_AUTHORITY_BUDGET_BYTES`, `FCP_FEDERATION_STORAGE_AUTHORITY_FLOOR_BYTES` | Set on the host; Compose passes both into the Flask container, where the authority reads them. |
| `storage_floor_bytes` | derived | Free space never consumed, whatever the budget says. Unset derives it from the volume; set it to override. |

A batch that does not fit is refused before any file is created: no partial
batch, no catalogue row, and no consumed bytes. The refusal reaches the writing
device as `allocation-exhausted`. Re-delivering a batch this device already
holds is answered from the catalogue and is never charged twice.

Refusal is not data loss. A recorder keeps its own complete local archive --
delivery never deletes it, and a local checkpoint never depends on a remote
commit -- so a refused batch stays on the recorder and its backlog grows until
room is made or another authority takes it.

Current inspection advertises the live allocation state with the candidate, so
a leader choosing a storage authority sees remaining capacity rather than only
that the device passed a 256-byte write probe.

### What this does not bound

The allocation bounds what this device accepts **from other Federation
members**. It does not bound this device's own disk use, and it does not
prevent FCP from filling a host drive.

Not covered: recorder raw capture and normalized JSONL, which have no retention
at all; completed outbox rows, whose compaction exists but is never called; the
Federation session event log, which is append-only with no compaction; and
everything Docker holds -- the image set every update rebuilds, the build
cache, and container logs, none of which are pruned or size-limited.

A device can still fill its drive with this allocation working exactly as
designed. See the [disk accounting audit](implementation/disk_accounting_audit.md)
for the full accounting and the follow-up work it names.

## Federation-visible JSONL data

Supported non-recorder `data/**/*.jsonl` can be published through Federation logical storage and materialized on connected workbench members inside the normal local `data/` scan boundary.

The compatibility boundary remains local-file based: remote content is authenticated, hash/size verified, and materialized locally before unchanged recursive JSONL consumers see it.

Important behavior:

- recorder JSONL keeps its separate checkpoint/manifest publication path;
- generic JSONL publication requires current Federation membership;
- producer identity is bound to the authenticated Federation actor;
- traversal/non-JSONL paths fail closed;
- chunks/manifests are verified before materialization;
- exact duplicate file content is deduplicated; and
- publication/mirroring is bounded per reconnect pass.

Browser uploads under the supported `data/` corpus are included by default in this generic JSONL bridge when they are JSONL. To withhold uploaded JSONL from Federation publication on a specific installation:

```text
FCP_FEDERATED_JSONL_PUBLISH_UPLOADS=0
```

The local generic JSONL mirror is also quota-bounded. `FCP_FEDERATED_JSONL_MAX_MIRROR_BYTES` controls that advanced deployment limit.

This still does not expose arbitrary host files outside the reviewed FCP data corpus.

## Standalone recorder control

From any trusted Federation device, open **Federation -> Recorders**.

A trusted operator can request a bounded scan on a connected standalone recorder and add/remove sources selected from that recorder's own latest scan. The scan executes on the recorder host.

Remote members cannot inject an arbitrary MTConnect URL/credential or unrestricted network scan.

## Check for software updates

Each host requires [local release approval](release_approval.md) for the exact current main tip. Branch trials are disabled by default and reserved for isolated development checkouts.

Open **Federation** on the **current operational leader** and choose **Check for updates**.

Other members can see resulting state but do not receive current-leader update controls.

The update system accepts only an exact commit on the approved repository `main`. Every participating host independently validates its checkout and requested target.

Typical results include:

- already running target;
- update available;
- activation required;
- dirty checkout;
- ahead/diverged checkout;
- offline/unavailable host; or
- bounded validation/activation failure.

A check does not apply an update.

## Update all devices

After reviewing the check, the current leader can choose **Update all devices**.

The rollout is manual. For each eligible normal FCP host, the host-owned agent:

1. revalidates the authenticated handoff, repository, branch, target, and clean tree;
2. permits only a fast-forward to the exact approved target;
3. rebuilds the required FCP runtime images;
4. restarts services;
5. preserves/resumes the saved device/Federation setup;
6. verifies required model/runtime readiness; and
7. reports success only when the running runtime proves the exact target commit.

A standalone MTConnect recorder is a native process rather than a Compose
service, so its host agent follows the same contract with a different
activation:

1. it revalidates the handoff, repository, branch, target and clean tree, and
   additionally refuses any target that changes Python dependency inputs, all
   while capture is still running;
2. it asks the running recorder to stop, naming the exact request, commit,
   supervisor, process ID and process-instance nonce it is for;
3. the recorder finishes its current capture/commit boundary and exits;
4. only then is the checkout fast-forwarded;
5. the supervisor starts exactly one replacement recorder; and
6. success requires that replacement to be a *different* process -- new process
   ID and new process-instance nonce, same supervisor -- running the exact
   target commit, with a fresh heartbeat and a connected Federation membership.

The successful UI state is **Updated**. A Git fast-forward alone is not success.

Each device is evaluated independently. One dirty/offline/failed member cannot make another member's result successful or failed.

Offline devices are not silently queued for later. Run another check after they reconnect.

## Host update-agent requirement

Normal FCP installations launched with the supported launchers start the bounded host update agent automatically:

### Windows

```cmd
start.cmd
```

### Linux/macOS

```bash
bash start.sh
```

A legacy Windows installation may need:

```cmd
migrate.cmd
```

### Standalone MTConnect recorder

A standalone recorder started with the supported launcher runs under a native
supervisor, and runs its host update agent inside the recorder process itself:

```cmd
start-tailscale-recorder.cmd
```

No separate updater command or process is needed, and no recurring manual Git
procedure is expected. There is one recorder process; do not look for a second
agent process beside it. **Check for updates -> Update all devices** covers the recorder like
any other member.

One-time bootstrap: a recorder installed before this capability existed cannot
install an updater that is not in its current checkout. Each such recorder needs
one manual move to current `main` first -- see
[Standalone MTConnect recorder](standalone_recorder.md#federation-software-updates).

A recorder started directly with `python start_recorder.py` runs without that
supervisor. It still records, and still reports update *checks*, but it cannot
activate an update by itself; use the supported launcher for hosts that should
participate in **Update all devices**.

## Run a device on a test branch

**Federation -> Software version** lists branches published by the approved FCP
source and can put selected reachable devices on one temporarily. The
coordinator serving the page is never a target.

The command a leader publishes names only an approved repository, a branch and
one exact commit. It carries no path, URL, interpreter, argument or environment
value, and every device revalidates all of it locally -- re-resolving the branch
against its *own* approved remote -- before anything stops.

On a standalone recorder the fallback is automatic and not optional: the exact
commit the recorder was proven to be running is pinned first, the trial runs
from a separate worktree so `main` never moves, and a trial that cannot prove a
healthy startup within its bounded window is replaced by the pinned version,
which then has to prove itself in turn. The result reports what actually
happened, including whether recording resumed.

The verdict on a trial is reached by a watchdog running from the device's
permanent checkout rather than by the branch under test, so a branch cannot pass
itself by omitting the check. A trial that ignores the request to stop is
reported rather than killed.

A device on a test branch is reported as such and is not queued by *Update all
devices*. Each one offers its own **Return to main · &lt;commit&gt;** control,
carrying the exact commit that device pinned.

## If an update fails

Inspect the per-device Federation result first, then on the affected host:

Windows:

```cmd
type data\federation\update-agent\result.json
docker compose ps
```

Linux/macOS:

```bash
cat data/federation/update-agent/result.json
docker compose ps
```

On a standalone recorder host the equivalent files are the recorder's own, and
its journal names the exact stage the activation reached:

```cmd
type data\federation\recorder-update-agent\result.json
type data\federation\recorder-update-agent\journal.json
```

A branch trial records its own outcome beside those, including the pinned
fallback and the verified recovery:

```cmd
type data\federation\recorder-update-agent\trial-result.json
type data\federation\recorder-update-agent\trial-journal.json
```

Do not use `git reset --hard`, `git clean`, delete Docker volumes, or remove Federation state simply to clear an update warning.

## Related guides

- [Quick start](quick_start.md)
- [Human users, sign-in, and permissions](human-authentication.md)
- [Tailscale Federation discovery](tailscale_federation_discovery.md)
- [Standalone recorder](standalone_recorder.md)
- [Server setup](server_setup.md)
- [Troubleshooting](troubleshooting.md)
