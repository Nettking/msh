# Server setup and deployment

Status: **current administrator guide**
Reviewed: **2026-08-25**

FCP is designed to run as a persistent device that may host several independent capabilities. The normal product setup does not assign the device one permanent role.

The supported default deployment starts:

```text
FCP device
  -> Federation relay
  -> Flask workbench and runtime
  -> managed recorder
  -> Ollama service
  -> bounded host update agent
  -> persistent data, results, model, Federation, and human-auth state
```

A browser on the same computer, or on another trusted LAN/VPN/Tailscale device when explicitly enabled, connects to the Flask workbench.

Do not expose Flask, the Federation relay, Ollama, or recorder control directly to the public internet. Use a trusted private network, VPN, Tailscale, or an authenticated HTTPS reverse proxy.

## Normal first installation

### Windows

Install Docker Desktop, then run:

```cmd
git clone https://github.com/Nettking/msh.git fcp
cd fcp
start.cmd
```

`start.cmd`:

- verifies that Docker is available and running;
- resolves safe host paths, ports, and persistent volume names;
- resolves the exact clean Git commit and bakes it into runtime images;
- builds the relay, Flask, and managed recorder images;
- starts relay, Ollama, recorder, and Flask;
- installs the configured Ollama model when it is missing;
- preserves existing device, capability-evidence, recorder, human-auth, model, and data state;
- starts one bounded host-owned update agent; and
- opens the workbench after readiness checks pass.

Windows web access is local-only by default through `127.0.0.1`, and the Federation relay host port is independently local-only through `127.0.0.1`. The launcher prints the resolved web URL and may select a different host web port if `5000` is occupied. Cross-device LAN pairing therefore requires an explicit relay bind as well as a reachable web bind; the Tailscale wrappers do this automatically using only the host's Tailscale address.

### Linux or macOS

From a fresh checkout:

```bash
git clone https://github.com/Nettking/msh.git fcp
cd fcp
bash start.sh
```

The POSIX launcher provides the same normal product composition, exact-build provenance, model verification, persistent state handling, and bounded host update agent.

Direct Compose remains available for development/troubleshooting:

```bash
export FCP_BUILD_COMMIT="$(git rev-parse --verify HEAD^{commit})"
docker compose up -d --build relay ollama recorder flask
```

Direct Compose keeps both the Flask workbench and Federation relay on host loopback unless you deliberately set reachable bind addresses. For trusted LAN/VPN access, set `FCP_WEB_BIND` explicitly; pairing also requires `FCP_RELAY_BIND`. Never publish these surfaces directly to the public Internet.

If you bypass `start.sh`, Federation-wide updates will not have their normal host-owned activation boundary unless you start the update agent separately.

## First human administrator

A fresh local FCP authority has no default username/password. Start FCP and open the browser. While the local human-user database is empty, normal browser requests redirect to:

```text
/admin/users/bootstrap
```

Create the first active administrator there with a valid email address and a confirmed password of at least 12 characters. The one-time anonymous bootstrap closes as soon as the first account commits.

A remotely paired Federation member with an empty local shadow-user database does not claim local human credential authority through this path. It continues through Federation human sign-in.

See [Human users, sign-in, and permissions](human-authentication.md).

## Capability-first browser setup

After human sign-in, the mandatory first-run flow is:

```text
Identity
  -> Federation
  -> Inspect
  -> finish setup
  -> open Federation
```

The steps have these boundaries:

1. **Identity** creates or loads the stable identity of this FCP device.
2. **Federation** reconnects, joins, or creates a Federation through an authenticated path.
3. **Inspect** records and persists the device's supported local capabilities.
4. **Finish setup** opens the normal workbench after accepted inspection evidence exists.
5. **Federation** provides the product overview and reviewed action surfaces for optional follow-up work.

Benchmarks and contribution decisions are optional after setup. Completing onboarding does not automatically grant recorder, language-model, compute, or storage contribution authority.

The installed product is capability-first. The former role-first runtime path is retired from normal operation. Retained legacy setup state, command aliases, and migration readers exist only where an upgraded installation still needs deterministic migration input; they do not define current product authority.

## Pairing another physical device

Generate a signed `FCP1-...` code on the **current Federation leader**. Browser-generated codes are one-use and valid for up to 10 minutes. A new code can be generated whenever another attempt is required.

Before generating the code, access the issuing FCP installation through a LAN/VPN address that the joining machine can reach. A `localhost` relay address is not reachable from another physical device. Normal `start.cmd`/`start.sh` keeps both web and relay host ports on loopback; use the Tailscale wrapper or explicitly set both `FCP_WEB_BIND` and `FCP_RELAY_BIND` to trusted reachable interfaces for LAN pairing.

After pairing, the joining installation persists a stable identity and public-safe reconnect binding. The pairing code itself is not a persistent credential.

See [Federation operations](federation_operations.md).

## Tailscale zero-touch Federation startup

For the normal multi-device v1 path, sign the hosts in to the same intended Tailscale tailnet. The first device uses `--fresh --initialize-federation`; each additional trusted workbench device uses `--fresh` once. Normal restarts use no startup mode, while `--resume` explicitly verifies saved state before reconciliation.

### Windows

```cmd
start-tailscale.cmd --fresh
```

### Linux/macOS

```bash
bash start-tailscale.sh --fresh
```

The wrapper uses only the local already-authenticated Tailscale CLI and delegates the reset/start boundary to the normal platform launcher. A fresh reset completes and verifies before discovery or enrollment begins. In the reviewed same-tailnet, same-owner, non-shared, non-tagged case, the joining device receives a signed, short-lived, one-use grant from the existing host responder and does not require a manually copied `FCP1-...` code. Manual signed pairing remains the explicit fallback for deployments where that trust path is intentionally not applicable.

FCP does not need a Tailscale API key, auth key, or OAuth credential for this normal zero-touch path.

See [Tailscale Federation discovery](tailscale_federation_discovery.md).

## Current operational leader and failover

The immutable Federation creator and current operational leader are separate concepts.

The authoritative coordinator tracks a monotonic leadership term. If the active leader remains offline beyond the bounded heartbeat/offline timeout and a valid connected successor exists, the coordinator can promote a deterministic successor. The former leader is then fenced from current-leader product controls.

Current-leader controls include reviewed member/invitation operations, pairing, software-update checks/rollouts, leader capability requests, and provider-management decisions.

If no connected successor exists, FCP fails closed rather than inventing one.

That promotion does **not** by itself provide replicated coordinator recovery. In a legacy single-coordinator deployment, loss of the authoritative coordinator/relay still blocks recovery. When `FCP_REPLICATED_CONTROL_PLANE_CONFIG` selects the configured three-voter deployment, an eligible surviving coordinator may recover committed authority state with a two-vote quorum; this requires the documented voter and credential prerequisites. See [Federation operations](federation_operations.md).

### Trusted storage writes require synchronized clocks

Before enabling trusted v1 storage write authority, configure UTC wall-clock
synchronization on the coordinator and every storage-provider host. The
absolute offset of each participating host from the deployment's trusted NTP
source must be known and no greater than **30 seconds**. This is derived from
the normal **300-second** storage authority lease: the bound is one tenth of the
lease and no more than half of the existing 60-second renewal margin.

Do not enable storage write authority when NTP is unhealthy, disabled, or its
offset is unknown. FCP does not run distributed clock consensus. The provider
still fails closed when a grant is future/not-yet-valid or expired, but the
application cannot infer an absolute host-clock offset from a single signed
grant; the 30-second NTP condition is therefore an operator deployment
requirement, not a substitute for the lease checks.

Human credential/password authority remains creator-backed and does not automatically move with operational leadership. See [Human users, sign-in, and permissions](human-authentication.md).

## Starting an existing device

A normal start preserves all existing state:

```cmd
start.cmd
```

On Windows, use the explicit resume operation after an update or migration when startup should reconnect the saved Federation and verify persisted capability evidence before opening the workbench:

```cmd
start.cmd --resume
```

On Linux/macOS:

```bash
bash start.sh --resume
```

The resume operation is evidence-preserving:

- it retains the existing identity and Federation;
- it loads the saved inspection snapshot rather than running inspection;
- it loads saved benchmark results rather than executing benchmark probes; and
- it leaves contribution authority to the long-running capability-first runtime reconciliation path.

`update.cmd` is retained only as a non-mutating retirement shim. It exits with code `2` and directs the operator to **Federation -> Check for updates -> Update all devices**. It does not fetch, fast-forward, build, start, stop, or resume FCP.

Normal product composition treats inspection and benchmark evidence as run-once evidence until a relevant structural dependency changes or an operator explicitly reruns it. Old evidence is not rewritten to appear newer merely because time passed.

## Migrate an older Windows installation

Use the one-shot migration entry point when an older Windows checkout predates the current launcher/update-agent and retained-volume selection logic:

```cmd
migrate.cmd
```

The migration bootstrap:

- accepts only the approved source repository and `main`;
- requires a clean checkout and fast-forward relationship;
- preflights Docker/Compose before mutating Git;
- preserves the current data/results paths, human-auth files, and device/Federation state;
- identifies the retained relay-state volume conservatively, using read-only inspection and the saved device identity when necessary;
- refuses to guess when multiple retained volumes remain ambiguous;
- uses only `git merge --ff-only` for source mutation;
- normalizes the supported Compose project and starts `start.cmd --resume`; and
- installs/starts the current host update agent for future Federation-wide rollouts.

It does not use `git reset`, `git clean`, stash, rebase, branch switching, `down -v`, or state deletion.

## Fresh-device reset

Windows:

```cmd
start.cmd --fresh
```

Linux/macOS:

```bash
bash start.sh --fresh
```

The launcher shows the exact reset boundary and requires typing `RESET`.

It removes human-auth/session state; device identity and keys; Federation membership, trust, pairing, discovery, onboarding, and authority state; capability, contribution, benchmark, provider, Activity, and job state; source and recorder configuration, recorder checkpoints/status/runtime state; analysis/results/digital-twin projections; and retained legacy setup state.

It intentionally preserves:

- the machine recording corpus under `data/sources` and its integrity metadata;
- immutable checkout scaffolding in the mounted application roots;
- Docker images;
- downloaded Ollama and provider model volumes;
- source code; and
- deployment settings such as `.env`.

The reset service validates every configured mutable path and recording integrity before its first deletion, then verifies the fresh state before any long-running FCP service can recreate runtime state.

Do not manually delete only part of Federation or human-auth state. Partial deletion can leave contradictory identity, membership, authority, or credential records.

## Federation-wide software updates

Each host requires [local release approval](release_approval.md) for the exact current main tip. Branch trials are disabled by default and reserved for isolated development checkouts.

The **current operational leader** can run **Check for updates** and then explicitly choose **Update all devices**.

The normal update path is manual. Each normal FCP installation's host update agent independently validates the exact approved commit, clean working tree, approved repository/branch, and fast-forward relationship before changing source or Docker runtime.

For an eligible FCP device, activation rebuilds `relay`, `flask`, and the Compose-managed `recorder`, resumes the saved installation, and reports success only after the running build commit matches the target and the required services are running.

The UI displays that successful `runtime_verified` state as **Updated** with a green indicator.

A standalone recorder launched directly with `python start_recorder.py` is not a normal host update agent and is not restarted by the normal Compose runtime activation. Administer that standalone checkout/process explicitly until a dedicated standalone-recorder update path exists.

See [Federation operations](federation_operations.md) for failure semantics and bootstrap requirements.

## Network access

### Local-only default

The supported launchers default Flask to:

```text
FCP_WEB_BIND=127.0.0.1
```

This is the safest normal setting when only the FCP computer needs the browser UI.

### Trusted LAN or VPN access

To allow another trusted computer to reach Flask, set the bind address before startup.

Windows Command Prompt:

```cmd
set FCP_WEB_BIND=0.0.0.0
start.cmd
```

PowerShell:

```powershell
$env:FCP_WEB_BIND = "0.0.0.0"
.\start.cmd
```

Linux/macOS:

```bash
export FCP_WEB_BIND=0.0.0.0
bash start.sh
```

Then open:

```text
http://<server-ip>:5000
```

Find the address with `hostname -I` on Linux or `ipconfig` on Windows.

If access fails, verify:

- both devices are on the same trusted LAN/VPN;
- Docker is running;
- the `flask` and `relay` services are healthy;
- the selected host port is allowed by the firewall; and
- the URL uses the port printed by the launcher when a fallback port was selected.

### Tailscale-specific bind

The Tailscale wrappers set `FCP_WEB_BIND` to the host's Tailscale IPv4 address before delegating to the normal launcher. This lets another trusted tailnet peer reach the workbench while preserving the normal product startup path.

## Persistent state

The default deployment persists:

| State | Default location |
| --- | --- |
| Recorded/imported data, capability/source config, recorder checkpoints, device and pairing state | `data/` |
| Human account database and auth secrets | `data/auth/` |
| Workflow and analysis results | `results/` |
| Federation coordinator authority database | retained relay-state Docker volume |
| Local Ollama models | Ollama model Docker volume |
| Headless provider models | model-provider Docker volume |
| Optional environment configuration | `.env` |

`.env` is local and ignored by git.

Use configured `FCP_DATA_DIR`, `FCP_RESULTS_DIR`, and volume-name variables when the deployment must store state outside the repository defaults.

## Standalone MTConnect recorder

The standalone recorder is the simplest way to place loss-aware capture on a machine that does not need another Flask workbench.

### First join and automatic discovery

Generate a normal `FCP1-...` pairing code on the current leader and run:

```bash
python start_recorder.py FCP1-...
```

On first configuration the launcher attempts the bounded private-network MTConnect scan, auto-selects discovered sources, creates/reuses a stable recorder identity, joins the Federation, starts recording, and starts independent publication/control workers.

After successful pairing, later starts can be:

```bash
python start_recorder.py
```

The source selection persists. A deliberately emptied source set is not automatically repopulated on restart.

Use an explicit scan network when needed:

```bash
python start_recorder.py FCP1-... --scan-cidr 192.168.10.0/24
```

or explicit sources for a controlled deployment:

```bash
python start_recorder.py Mazak=http://192.168.10.20:5000
```

### Remote recorder administration

From any trusted FCP device in the same Federation, open:

```text
/federation/recorders
```

Select a connected standalone recorder to request a bounded scan or add/remove sources.

The scan executes on the recorder host. Remote additions can select only opaque source IDs returned by the recorder's latest local scan; they cannot inject arbitrary URLs or credentials. Source removals affect future capture and do not delete existing telemetry/checkpoints.

### Local-first publication

Recorder capture commits locally before Federation delivery. Checkpoint-committed data is reconciled into a durable publication outbox and sent through the session-owner logical-storage authority. Relay/storage outages do not block MTConnect polling; the backlog retries later.

Pairing/current-leader authority and storage/session-owner authority are separate boundaries.

See [Standalone recorder](standalone_recorder.md) and [`catalog/standalone-recorder_v2/README.md`](../catalog/standalone-recorder_v2/README.md).

## Federation-visible generic JSONL

Supported non-recorder `data/**/*.jsonl` can be published through Federation logical storage and verified/materialized on connected workbench members.

Browser-uploaded JSONL is included by default. To withhold uploaded JSONL from Federation publication on one installation:

```text
FCP_FEDERATED_JSONL_PUBLISH_UPLOADS=0
```

The generic local mirror is quota-bounded through `FCP_FEDERATED_JSONL_MAX_MIRROR_BYTES`. Recorder telemetry keeps its separate checkpoint/manifest path.

## Advanced deployment shapes

The following shapes remain useful for administration and development. They are local process selections, not permanent product identities and not contribution authority.

### Default multi-capability device

```bash
docker compose up -d --build relay ollama recorder flask
```

### Flask without background orchestration

Set:

```text
FCP_SKIP_ORCHESTRATION=1
```

Then start the normal services. This is intended for inspection and debugging.

### Headless language-model provider

A Docker-capable laptop can provision a separate Ollama endpoint:

```bash
docker compose --profile provider up -d model-provider
python3 -m catalog.federation.model_resource_pull \
  --target model-provider --model "${FCP_PROVIDER_MODEL:-smollm2:360m}"
```

The provider publishes port `11434` on loopback by default. To allow a trusted
peer, follow [the provider binding instructions](connected_capabilities.md#enable-a-trusted-peer-explicitly).
Review older `.env` files for `FCP_PROVIDER_BIND=0.0.0.0` before starting a provider.
The process selection alone does not grant Federation contribution authority.

### One-shot preparation

```bash
docker compose --profile prep run --rm prep
```

### One-shot Observer Phoenix synchronization

```bash
docker compose --profile observer-sync run --rm observer-sync
```

### Command/bootstrap compatibility aliases

`setup_fcp.py` may still accept older deployment-mode spellings for compatibility. They normalize to role-free command profiles that select local processes only. They do not persist a permanent device role and cannot enable recorder, AI, compute, storage, job, or artifact authority.

## Upload ingress and host storage

Uploaded bytes are the only request data FCP writes to disk before a route
runs, so the boundary that keeps them bounded is worth stating exactly.

### What the application guarantees

These hold for any WSGI server, because they are enforced inside the process:

- Every multipart part that declares a filename is materialized through
  `FCPRequest._get_file_stream`. That is the single funnel Werkzeug uses, so
  there is no second path to disk.
- On `/data-upload`, parts are written into an FCP-owned spool under
  `FCP_DATA_UPLOAD_REQUEST_SPOOL_DIR` (default `data/imports/request-spool`).
  The spool reserves bytes and inodes from the process-wide host-resource
  controller before the root is created, enforces per-file and per-request
  byte ceilings while writing, and releases the reservation on every exit
  path. Under host-resource pressure the upload is refused before any file is
  created. Because the reservation is process-wide, concurrent uploads are
  bounded in aggregate, not just individually.
- On every other endpoint a file part is refused with `413` at the part
  header, before the parser is given anywhere to write. No route besides
  `/data-upload` reads `request.files`, so nothing is lost by refusing. Plain
  multipart fields still parse normally; only parts with a filename are
  refused.
- A declared `Content-Length` above the upload budget is rejected before form
  parsing begins. A request with no `Content-Length` and no
  `wsgi.input_terminated` fails closed on Werkzeug's empty-stream fallback
  without creating the spool.
- `create_app()` calls `validate_request_ingress_contract()` and refuses to
  start unless `request_class` is `FCPRequest` and `MAX_CONTENT_LENGTH`,
  `FCP_DATA_UPLOAD_MAX_TOTAL_BYTES`, and `FCP_DATA_UPLOAD_MAX_FILES` are all
  positive. An unset `MAX_CONTENT_LENGTH` would leave a terminated
  unknown-length stream unbounded, so it is a startup error, not a warning.

Without the funnel, Werkzeug's `default_stream_factory` writes parts to a
`SpooledTemporaryFile` that rolls over to the operating-system temporary
directory after 500 KiB — storage this process does not own, measure, or
reserve, and in the container image a different filesystem from the `data/`
bind mount.

### What the deployment must provide

One prerequisite is genuinely outside application code: **the WSGI server must
not buffer the request body to disk before invoking the application.** Nothing
the application does can un-write bytes an upstream layer already spooled.

The supported deployment satisfies this. `docker-compose.yml` publishes the
`flask` service directly with no reverse proxy, and the entrypoint runs
`app.run(..., threaded=True)`, which is Werkzeug's `run_simple`. That server
sets `wsgi.input` to the connection's socket file and wraps
`Transfer-Encoding: chunked` bodies in `DechunkedInput` with
`wsgi.input_terminated`. Neither touches storage: bodies stream from the
socket, and the FCP spool is the first and only place they land.

If you put FCP behind a different WSGI server or a buffering reverse proxy,
that layer owns the pre-application bound and must be configured for it —
for example `client_max_body_size` and `proxy_request_buffering off` on nginx.
FCP does not silently assume it held: the first upload records how the body
arrived, and a body that arrived as a regular file is logged as
`WSGI request body arrived as a regular file`. Treat that line as a
misconfigured ingress, not as noise.

## Ollama configuration

The default local model is selected through:

```text
FCP_AI_MODEL=llama3.2:3b
OLLAMA_BASE_URL=http://ollama:11434
```

Install or retry the configured local model with:

```bash
docker compose up -d ollama
python3 -m catalog.federation.model_resource_pull \
  --target ollama --model "${FCP_AI_MODEL:-llama3.2:3b}"
```

The local Ollama service and the headless provider use separate persistent model volumes.

## Managed recorder configuration

The Compose-managed recorder shares the current capability configuration and writes normalized JSONL under the recorder data tree. Recorder configuration and recorder contribution authority remain separate.

The recorder state is stored under:

```text
data/source_state/
```

and preserves sequence tracking across normal restarts.

The managed recorder is rebuilt/restarted when its containing normal FCP device completes a verified Federation software update.

## Common commands

Start the supported product:

```cmd
start.cmd
```

or:

```bash
bash start.sh
```

Inspect service state:

```bash
docker compose ps
```

View logs:

```bash
docker compose logs -f
```

Stop containers while preserving mounted data and named volumes:

```bash
docker compose down
```

Software updates are performed from the current leader's Federation surface: **Check for updates** -> **Update all devices**. The same path applies to a one-device Federation.

`update.cmd` is retained only as a non-mutating retirement shim and returns nonzero rather than performing an update.

## Related documentation

- [Quick start](quick_start.md)
- [Human users, sign-in, and permissions](human-authentication.md)
- [Federation operations](federation_operations.md)
- [Tailscale Federation discovery](tailscale_federation_discovery.md)
- [Standalone recorder](standalone_recorder.md)
- [Connected capabilities](connected_capabilities.md)
- [Troubleshooting](troubleshooting.md)
- [Federated session network](federated_session_network.md)
- [Capability-first Federation plan](implementation/federation/active/capability_first_federation_plan.md)
