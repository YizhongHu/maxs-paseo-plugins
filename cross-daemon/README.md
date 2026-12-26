# Cross-daemon

A [Paseo](https://paseo.sh) plugin that lets agents on different Paseo daemons list, message, start
and archive each other. Requires **Paseo 0.19.1 or newer**, installed on every daemon that takes part.

## Switching a daemon on

Open **Settings → Plugins → cross-daemon ⋯ → Settings**. **This daemon** has the switch for that
host and the daemons it can reach. **All daemons** lists every daemon the app is connected to, each
with a switch and the daemons it can reach. Switches are off by default. Daemons that are switched
on can reach each other, as **Per-daemon access** allows; a switched-off daemon shares no link and
keeps no peers. A daemon without the plugin, or offline, is shown but cannot be switched.

While the app is open it syncs every host that has the plugin, one sync at a time: at connect, after
a switch change, and every minute. Each daemon gets the names and links of the other switched-on
daemons. The app is the only party that can reach every daemon, so a peer list changes only while
it is open; daemons keep their last list when it closes.

Switching off clears that daemon's peer list at once. The other daemons drop it at their next sync.

Every daemon must run version 0.11.0 or newer for the sync to include it. Until then, daemons on
older versions and newer ones keep the links they already have to each other, but get no new ones.

A daemon that does not answer a sync, for example a sleeping Mac, keeps its place on its peers'
lists until it answers switched off.

## Per-daemon access

Each daemon chooses, in its own settings, which daemons it talks to. Open **Settings → Plugins →
cross-daemon ⋯ → Settings → Per-daemon access** for that host:

- **Daemons not set below**: **Allowed** (the default) or **Blocked**. It applies to every daemon you
  have not set, including daemons added later. The default keeps every existing link working.
- For each other daemon, two switches:
  - **_peer_ can reach this daemon**. Off: this daemon gives that daemon no link and no password.
  - **This daemon can reach _peer_**. Off: this daemon keeps no link to that daemon, and its agents
    cannot reach it.

A link works only when both daemons allow it: the caller must allow reaching the peer, and the peer
must allow the caller to reach it. For example, to let a daemon talk only to two others, set
**Daemons not set below** to **Blocked** on it and switch both directions on for those two.

Each daemon enforces its own choices, not the app:

- A daemon gives its link and password only through the plugin's `grant-access` call. It answers
  with one grant for each daemon its settings let reach it. The app passes each grant only to the
  daemon it names.
- A daemon refuses to store a peer it may not reach, and drops one at once when you block it.
- Unreadable settings count as switched off: the daemon gives no link and keeps no peers.
- If two hosts in the app give the same server ID, neither gets or gives a link, and each is told to
  drop the links it holds.

### Limits

Blocking stops a daemon giving its link. It cannot take back a link a peer already has:

- A peer drops the link at the next sync while the app is open and both are online.
- A peer on an older version, or one that does not play by the rules, can keep it. The settings show
  **It still holds this daemon's link** while a blocked peer still lists this daemon.
- To cut such a peer off, change this daemon's password, then enter the new one in **This daemon's
  password**. A daemon with no password is reachable by anyone with its link, so give a daemon you
  must protect a password.

The app's sync addresses each grant by the server ID each daemon reports. A daemon that runs hostile
code can report the ID of another daemon that is offline at that moment, and so get the grants for
it. The app already trusts every daemon it connects to, so connect only daemons you trust that far.

## Links

Each daemon gives its own relay pairing link, the same as `paseo pair`, only while it is switched
on, and only to the daemons it lets reach it. A pairing link grants full control of that daemon. Peers are stored owner-only in
`$PASEO_HOME/plugin-data/cross-daemon/`, which keeps other users out but not the daemon's own
agents: they run as the same user. The cross-daemon tools never print a link.

## Interim relay carrier

The package contains an interim plugin-RPC carrier for a future caller that supplies a handler. It uses the unsupported
internal `DaemonClient.invokePluginRpc` API from
`@getpaseo/client/internal/daemon-client`; it is deliberately isolated to
`server/relay-carrier.server.ts` and is not exposed through the public `PaseoApi` host client. A
pairing link and relay password are the transport gate. The receiver cannot see the caller daemon,
so a per-peer allowlist cannot be enforced at the receiver; callers must retain the existing
cross-daemon access policy as their local gate.

Compatibility is configured in `shared/relay-compatibility.json` (`"schema": 1`,
`"policy": "capability"`, `"minPaseoVersion": "0.19.1"`, `"verifiedPaseoVersions": ["0.19.1", "0.20.2"]`,
`"carrierProtocol": { "min": 1, "max": 1 }`, `"selfTest": { "operation": "carrier.hello",
"deadlineMs": 10000 }`). `shared/relay-carrier.shared.ts` derives its version policy and protocol
constants from that contract file, and `shared/relay-compatibility.json` ships in the package so
external deployment and provisioning tooling may read it directly.

Under `"policy": "capability"` (the default), both local and peer daemons must be at least
`minPaseoVersion` (`0.19.1`), and each new peer session runs a fail-closed pre-dispatch compatibility
gate before any request is dispatched (`executionStarted: false`, never `outcome-unknown`):

1. **Local host probe** (memoized per process, on both caller and receiver): verifies that
   `DaemonClient` (`connect`, `close`, `getLastServerInfoMessage`, `invokePluginRpc`),
   `parseConnectionOfferFromUrl`, and `buildRelayWebSocketUrl` resolve from the running daemon, and
   that the local Paseo version is known and meets `minPaseoVersion` (or is listed under `"allow-list"` / `"exact"`).
2. **Peer `server_info`** (checked on every connect): verifies that the peer reports a valid Paseo
   version meeting `minPaseoVersion` (or listed under `"allow-list"` / `"exact"`) and advertises
   `features.plugins === true`.
3. **`carrier.hello` self-test**: when no passing self-test is cached for the current peer session
   `(peerServerId, peerVersion, localVersion, pluginVersion)` and pairing link, runs the
   non-mutating `carrier.hello` operation inline on the same connection before dispatching the real
   operation (and at startup for `remoteTargets` peers). Passing self-tests are cached per peer
   session with a bounded TTL and re-run on TTL expiry, reconnect/transport failure, version change,
   or plugin reload. Completed invalid replies fail closed and are cached as failures until a key
   field changes or the plugin reloads. Versions at or above `minPaseoVersion` that are not in
   `verifiedPaseoVersions` emit one warning per session in the plugin log once the self-test passes.
4. **Legacy peer handling**: if a peer answers `carrier.hello` with `unavailable` and
   `executionStarted: false`, it is allowed only when its Paseo version is in
   `verifiedPaseoVersions` (with a warning); unverified versions fail closed.

`cross-daemon.relay` always registers the non-mutating `carrier.hello` self-test operation whenever
the plugin loads (regardless of target-relay settings or test environment flags). It accepts
`{ nonce, protocol: { min, max } }` and replies with
`{ nonce, serverId, protocol: { min, max }, plugin, paseo, operations }`. Setting `"policy"` to
`"allow-list"` restricts both daemons strictly to `verifiedPaseoVersions`; `"exact"` restricts to a
single entry.

### Version-change alert and relay status

The plugin keeps an owner-only (`0600`) status snapshot in
`$PASEO_HOME/plugin-data/cross-daemon/relay-status.json` with the local Paseo version, plugin
version, local host probe status (`"ok"` or `"fail"`), `previousPaseo`, any single-per-session
unverified-version warning, and each checked peer's latest self-test result (`pass`, `pass-legacy`,
`fail`, or `unreachable`, plus negotiated protocol range and any warning or failure reason). Every
self-test result updates this file.

At plugin start, the plugin checks the current local Paseo version and host probe against the
recorded `local.paseo` in `relay-status.json`. When no record exists yet, or when the local Paseo
version differs from the recorded one, it self-tests all outbound-allowed peers, updates
`relay-status.json`, logs the summary (`cross-daemon: recording Paseo <new>; relay self-test: ...`
on first record, or `cross-daemon: Paseo changed from <old> to <new>; relay self-test: <n> passed, <m> failed, <k> unreachable`
when changed), and sends a `server.notifications.send` alert (`key: "cross-daemon-paseo-version"`) if
the host notification API is available (notification failures never block plugin startup). When
the recorded local Paseo version is unchanged, the plugin refreshes `local` metadata without
emitting an alert or notification.

### Rollout constraint

Older `cross-daemon` releases before the capability gate still enforce an exact `0.19.1` version
pin on peers. When upgrading a multi-daemon deployment across Paseo versions, install a capability-gated
`cross-daemon` release on every participating daemon while all daemons are still running Paseo
`0.19.1`. Only after every daemon runs the updated plugin may individual daemons upgrade Paseo to
newer versions (such as `0.20.2`). If a daemon upgrades Paseo before an older caller updates its
plugin, calls from the older caller fail closed with `version-mismatch` before dispatch.

Paseo compiles a plugin from its installed folder, and a Git install has no `node_modules` there,
so the plugin never imports `@getpaseo/client` or a runtime `@getpaseo/protocol` module by name.
`server/host-runtime.server.ts` loads `DaemonClient`, `parseConnectionOfferFromUrl` and
`buildRelayWebSocketUrl` at call time from the running daemon's own packages (resolved from the
plugin process's `process.argv[1]`, falling back to the working directory's `node_modules`, as
under Vitest), and `relay-carrier.server.ts` declares local structural types for the client
configuration it passes. A host without these packages fails only the carrier call, not plugin
startup. Both the local daemon and the peer daemon are checked before dispatch; incompatible or
unknown versions log the reason locally and fail with a typed `version-mismatch` error.

The `@getpaseo/client` and `@getpaseo/protocol` devDependencies serve only the unit tests and the
local-checkout fallback; the plugin bundle contains neither. `@getpaseo/plugin` and
`@getpaseo/protocol` remain at `0.9.2`. The `esbuild` (`0.25.12`) and `typescript5` (TypeScript `5.9.3`)
devDependencies mirror the Paseo `0.19.1` plugin compiler rules (`server/plugin-compile.test.ts` checks
every non-test source against those mirrored import rules and bundles a copy of the plugin with no
reachable `node_modules`). Note that `plugin-compile.test.ts` mirrors the `0.19.1` compiler
specifically; compiler rules in newer Paseo releases are not re-mirrored in that unit test and are
validated via real-daemon cross-version integration tests.

Each request carries protocol version, UUID request ID, operation, a relative deadline budget,
mutating flag and payload. Requests remain capped at 256 KiB. The carrier response envelope allows
4 MiB target replies plus envelope overhead; each registration defaults to a 256 KiB response cap
and may configure up to 4 MiB. Oversize replies use the typed hint
`reply too large: page or filter (keys/limit/includeBody=false)` and are never truncated.
Replies echo the request ID and use typed errors for malformed, oversize, version mismatch,
unavailable, timeout, outcome-unknown, handler failures, manifest drift and unknown registrations.
A timed-out or lost mutating reply is
`outcome-unknown` with no automatic retry; reconcile with a later read. This layer provides a
local target registry/executor and bounded MCP forwarding through the generic carrier described
below. Injection remains future work. Installation/reload remain out of scope.

The real-daemon acceptance check is opt-in so the default suite never starts daemons:

```bash
npm run test:real-daemon
```

It creates two temporary homes, configures ports 17691 and 17692, makes a clean Git clone of the
committed plugin (no `node_modules`), installs it into those homes with
`paseo plugin add file://<clone> --ref <commit> --path cross-daemon` (never a shared plugin
directory), enables two test-only hooks, and pairs the homes through
their relay offers. The test client invokes A's installed trigger RPC; A's plugin discovers its
own host version and calls B through the carrier, B's echo returns B's server ID, and the test
then repeats from B to A. This is the daemon-plugin A→B→A path, with the test client only invoking
the narrow trigger RPC. Both daemons are then stopped and both homes, including their logs, are
removed; no logs are retained under `/tmp`.

The hooks are off by default and are enabled only with `PASEO_CROSS_DAEMON_TEST_ECHO=1` in the
isolated test daemons: the `cross-daemon.test-relay-trigger` RPC accepts the one paired test peer
and an echo payload, then starts one fixed non-mutating `echo` carrier call from the installed
plugin. The `cross-daemon` `cross-daemon.relay` handler returns the local server ID with the echo
payload. The trigger does not accept an operation or mutating flag and rejects a second/different
peer. They are not product forwarding or a target registry.

## Passwords

A daemon with a password refuses a pairing link on its own. Paseo keeps only a hash of that
password, and the app does not show plugins the passwords it holds, so enter the password once in
that daemon's own **This daemon → This daemon's password**. The plugin keeps it sealed in
`$PASEO_HOME/plugin-data/cross-daemon/own-password.json` and gives it, with the link, to the other
switched-on daemons it lets reach it, at each sync. They store it sealed with that peer and pass it to the CLI as
`PASEO_PASSWORD` only for calls to that daemon, never on the command line and never to another
daemon. No tool or listing shows a password. **Forget** stops giving it; peers drop it at their next
sync. Without it, calls to that daemon fail with `Password required`.

### A peer's password

When nobody can enter a daemon's own password on that daemon, enter it on the daemon that calls it
instead: **This daemon → Password for** *peer name*, then **Save**. Only peers that give no password of their
own get this row. The plugin keeps it sealed in
`$PASEO_HOME/plugin-data/cross-daemon/peer-passwords.json`, apart from the peer list, so a sync never
drops it. It is used only for calls from this daemon to that peer. If the peer later gives its own
password, that one wins, because the peer's owner keeps it current. **Forget** drops it. The
password stays while the peer is switched off, so it works again when the peer comes back.

### How passwords are stored

No password is stored in plain text. Each one is sealed with AES-256-GCM under a key derived from
the daemon key Paseo keeps in `$PASEO_HOME/daemon-keypair.json`, so a copy of the plugin's folder on
its own reveals no password. Anyone who can read `$PASEO_HOME`, including the daemon's own agents,
which run as the same user, can still open them. The files are owner-only.

At its first start, version 0.10.0 seals the plain files that earlier versions wrote and replaces
them. Nothing needs to be entered again.

If Paseo makes a new daemon key, for example after its keypair file is lost, the passwords sealed
under the old key can no longer be read, nor can a damaged one. The plugin keeps running and does
not use them. It logs, without the password, each one that must be entered again, and the settings
say the same:

- This daemon's own password: **This daemon → This daemon's password**.
- A password entered here for a peer: **This daemon → Password for** *peer name*.
- A password a peer gives itself comes back at that peer's next sync.

## Agent tools

Every new agent of a supported provider on a daemon with the plugin gets a `cross-daemon` MCP
server, plus one `relay-<slug>-<hash>` server per selected remote target (see
[Relay server names](#relay-server-names)). Supported providers:

- Claude and Codex, including account providers that extend them: tools are pre-approved.
- OpenCode and custom ACP providers: tools are injected without pre-approval, because a tool policy
  turns off OpenCode's auto-accept.
- Antigravity: tools are injected without pre-approval. Paseo forwards MCP servers to it but has no
  tool policy for it, and refuses to create an Antigravity agent that has one.

Other providers are left unchanged: Paseo refuses to create them with MCP servers or tool approvals.
A provider name that only looks like a supported one gets nothing.

Antigravity also loads its own global MCP config. If that config already defines a server named
`cross-daemon`, the agent sees two servers with that name, and Antigravity decides which one it
keeps. `relay-` names do not collide with it.

An agent keeps the tools it was created with. Agents created before the plugin, or before an
update that adds a tool, do not see the new tools.

Codex does not pass `PASEO_AGENT_ID` to MCP servers, so a message from a Codex agent cannot say
which agent sent it, and the receiver cannot reply to it.

### Relay server names

Normally a remote target's server is named `relay-<slug>-<h8>`, at most 27 characters (or up to 35
characters when expanded to 16 hex digits on a collision):

- `slug` is the target's registration name with every character outside `[A-Za-z0-9_-]` replaced by
  `_`, cut to 12 characters, with trailing `-` and `_` removed. A target name with none of those
  characters left gives `relay-<h8>`.
- `h8` is the first 8 hex digits of the SHA-256 of the target's structured key (peer and target).
  The target's proxy file is `target-proxy-<first 32 of the same digest>.cjs`, so the server name
  matches its proxy file. Different peers serving the same target get different names.

For example, `work-item-tracker` on one peer becomes `relay-work-item-tr-f1de8c51`. If two selected
targets get the same short name in one agent, both use 16 hex digits instead (`relay-<slug>-<h16>`,
at most 35 characters). If they still match, the first in `remoteTargets` order keeps the name and
the other is not injected, with a warning.

Providers build each tool's full name from the server name and the tool name, and cap its length:

| Provider | Full tool name | Limit | Over the limit |
| --- | --- | --- | --- |
| Claude | `mcp__<server>__<tool>` | 128 | tool not sent to the model |
| Codex | `mcp__<server>__<tool>` | 128 | tool renamed by Codex |
| Antigravity | `mcp_<server>_<tool>` | 64, `[a-zA-Z0-9_-]` only | tool dropped |
| OpenCode, custom ACP | as Antigravity (not measured) | 64, `[a-zA-Z0-9_-]` only | depends on the model API |

With the normal 27-character server name, tool names up to 32 characters fit Antigravity and up to 94 fit
Claude and Codex. When a tool's full name breaks the rule of the agent's provider, the plugin still
injects it unchanged, and agent creation goes on, but it logs one warning per server (deduplicated per
plugin session), naming the target, server, provider, limit and each such tool with its full-name
length. Read it with `paseo plugin logs cross-daemon`.

If the agent already has an MCP server with a relay server's name, the plugin keeps the agent's
server, adds no approvals for it, and logs a warning.

Agents created before this naming keep the server names they were created with; their proxy files
and routing are unchanged.

## Tools

| Tool | What it does |
| --- | --- |
| `list_daemons` | The daemons this one can reach, by name and server ID. |
| `list_workspaces(daemon)` | That daemon's workspaces. |
| `list_agents(daemon)` | That daemon's agents, with status and folder. |
| `get_agent_activity(daemon, agentId, tail)` | An agent's recent activity. |
| `send_agent_prompt(daemon, agentId, prompt, activeTurnBehavior, notifyOnFinish)` | Sends a message with required `activeTurnBehavior` (`queue`, `steer`, or `interrupt`); see below. |
| `create_agent(daemon, cwd, prompt, mode, provider?, title?, notifyOnFinish)` | Starts a new agent; see below. |
| `archive_agent(daemon, agentId)` | Archives an agent that `create_agent` started, and the workspace it made for it. |

`daemon` is a name or a server ID; use the server ID when two daemons share a name.

## Starting and archiving agents

To hand new work to another daemon, start a fresh agent with `create_agent`. Do not message an
unrelated idle agent and ask it to relay the job. To give work to a particular agent, message it
with `send_agent_prompt`.

- The agent starts in exactly `cwd`, an absolute path on that daemon. It joins that daemon's
  workspace for the folder, if there is one, or else a new local workspace. It never joins the
  caller's workspace.
- The agent starts in `auto` permission mode unless `mode` names another, such as `acceptEdits` or
  `default` (always ask). Claude and Codex both have `auto`.
- Pass `provider` (such as `claude`) unless you know the daemon has a default: a daemon without one
  refuses the call.
- Its first message carries the same sender header as `send_agent_prompt`, so it can reply.
- The tool returns the new agent's ID, for `get_agent_activity`, `send_agent_prompt` and
  `archive_agent`.
- With `notifyOnFinish` (on by default), the caller is told when the agent finishes, as for
  `send_agent_prompt`.
- `paseo run` takes the prompt on its command line, so a first prompt is at most 30,000 characters,
  and other users of the calling machine can see it in `ps`.
- If the start times out, or the first prompt does not start, the tool says so. It does not report
  a start it cannot confirm.

`archive_agent` closes only agents that `create_agent` on this daemon started, so it cannot close
someone's own session by mistake. The record of those agents survives a restart. It refuses an agent
that is still working, and does not force one to stop.

After the agent, `archive_agent` archives the workspace that `create_agent` made for it. Archiving a
workspace archives every agent in it and closes its terminals, so the workspace is kept while any
other agent on that daemon is in the same folder. When a daemon has 200 agents or more, the plugin
cannot see them all, so it keeps the workspace. A workspace that `create_agent` did not make is never
archived.

The CLI shows each agent's folder but not its workspace, so the check goes by folder. An agent put
in that workspace with a different folder is archived with it. Paseo's own tools do not do this:
they give an agent its workspace's folder.

## Sending messages (`queue`, `steer`, and `interrupt`)

`send_agent_prompt` requires `activeTurnBehavior` (there is no default; omitting it is refused with
an error naming `"queue"`, `"steer"`, and `"interrupt"`). Before sending, decide whether the message
is needed at all, put its urgency tag on the first line, and pass the matching tier (delivery mirrors
`paseo send --behavior`):

- **`"queue"` (`[routine]`):** Never interrupts a working agent. Use for reports, ready PRs,
  completion, non-blocking questions, and batch FYIs. If the agent is idle, the message goes at once
  with `paseo send --behavior queue`. If it is working (or earlier messages are waiting), the
  message is buffered in the plugin's local queue and delivered in order every 15 seconds once the
  agent becomes idle. The queue survives a restart; entries already persisted in `queue.json`
  without a tier continue to deliver as `"queue"`.
- **`"steer"` (`[urgent]`):** Joins the target agent's running turn (or waits until the turn ends if
  the remote agent's provider cannot steer, because agent-originated sends pass `PASEO_AGENT_ID`).
  Use only when waiting costs real time or resources; an unread steer is lost if the turn stops, so
  follow up if it is not acknowledged. Any earlier locally queued messages for that agent are
  flushed into the remote daemon's queue ahead of it in order. Requires the peer daemon to be
  reachable immediately (never held offline).
- **`"interrupt"` (`[stop]`):** Cancels the target agent's running turn and starts a new turn with
  this message, carrying any earlier locally queued messages for that agent ahead of it in order.
  Use only to stop harmful or irreversible action. Requires the peer daemon to be reachable
  immediately (never held offline).
- Each message says which agent and daemon sent it and how to reply. The app shows a received
  message, finish notice or not-delivered notice as a compact row; a message or finish notice
  expands to its text. Calls to `send_agent_prompt`, `create_agent` and `archive_agent` show as
  compact rows too; a send or create expands to its prompt.
- With `notifyOnFinish` (on by default), the sender is told when the agent finishes, with its last
  message. Finish notices are always delivered with `--behavior queue` once the sender is idle, so
  they never interrupt the sender.

The plugin checks and sends to one agent at a time, and passes `--behavior queue` on queue-tier
deliveries so even a turn started between check and send is queued instead of interrupted.

Limits, each reported to the sender:

- A message that waits more than 24 hours is dropped, as is a message to an agent that is archived,
  missing or ambiguous.
- A send cut off by a restart or a timeout is not repeated: it may have been delivered.
- At most 20 messages wait per agent, and a prompt is at most 50,000 characters.
- A finish notice is given up after 24 hours.

Every line the plugin adds to a message or notice carries a random marker, so text inside a message
cannot pose as the sender or as a reply target.

## Install

Install it on every daemon that takes part, then switch each one on in the app:

```bash
paseo plugin install paseo-cross-daemon
```

That installs the npm package. To install from Git instead:
`paseo plugin install https://github.com/maxwell-01/maxs-paseo-plugins.git:cross-daemon`.
Update with `paseo plugin update cross-daemon`.

## Local MCP targets

The server-side `laptopTargetRegistry` is an in-process registry for named loopback HTTP MCP
targets. A registration keeps its URL and authorization headers on the laptop; relay requests
carry only the stable target name, operation and bounded arguments. The executor discovers
`tools/list`, hashes the tool list as its manifest, and forwards one bounded `tools/list` or
`tools/call` request. Unknown or disabled names are rejected before target contact. A changed
manifest is reported as `manifest-drift` and must be rediscovered before calling.

The target client speaks Streamable HTTP: it sends `initialize`, negotiates the supported
`2025-06-18` protocol version, then sends `notifications/initialized`. The HTTP 202 reply to that
notification may have an empty body, a body of JSON whitespace, or the JSON value `null`; any other
body is rejected. It carries an optional
`Mcp-Session-Id`, sends the negotiated `MCP-Protocol-Version` and required JSON/SSE `Accept`
headers, validates JSON-RPC IDs/envelopes/statuses, and frames both JSON and SSE replies. A 404
session expiry reinitializes reads through one serialized, generation-bound session state machine;
stale 404s cannot retire a replacement session, and discarded response bodies are cancelled. Mutations
are never retried after their request body is sent. `tools/list` follows cursors for at most 32 pages,
rejecting cycles or longer pagination as `oversize`. The executor deliberately discovers before each
call so every mutation is checked against the current manifest and session rather than using a stale
cached tool list.

The carrier caps request deadlines at 120 seconds (well below Node's timer limit), including the
caller-side setup timer. One effective deadline and abort signal covers initialization, discovery,
session recovery, and the target call. Request/response bytes and SSE event count are bounded while
streaming. A mutating target call that times out, loses its relay reply, fails validation after
dispatch, or exceeds a response cap remains `outcome-unknown`; it is never retried automatically.
Cancellation has three explicit boundaries: before dispatch it sends zero requests and returns a
typed disabled/cancelled error with `executionStarted=false`; after dispatch but before a complete,
validated reply it returns `outcome-unknown`; after a complete, validated reply it returns that real
result even if cancellation is observed immediately afterward.
Callers can distinguish the first case by the `unavailable` code with `executionStarted=false`, which
means nothing was sent; `outcome-unknown` means the request may have run.
The registered relay RPC wrapper passes the carrier deadline and abort signal into target execution;
the target's shorter registration deadline is combined with that parent context. The relay receiver
cannot authenticate the originating daemon or enforce a per-peer ACL: the pairing link and relay
password are the trust gate, as with the existing cross-daemon operations.

The production population path is an owner-only local file named `targets.json` in the plugin host
data directory. It must be a regular file owned by the running user with mode `0600`; invalid files
are rejected. The exact format is a versioned object with at most 32 `targets`:

```json
{
  "version": 1,
  "targets": [
    {
      "name": "example-target",
      "url": "http://127.0.0.1:<port>/mcp",
      "deadlineMs": 30000,
      "maxRequestBytes": 262144,
      "maxResponseBytes": 262144,
      "manifest": null,
      "enabled": false,
      "headerRefs": { "authorization": "example-token" }
    }
  ]
}
```

`version` is currently `1`. Each registration has a unique stable `name` using letters, numbers,
periods, underscores or hyphens; a loopback `http` or `https` `url`; positive integer
`deadlineMs`, `maxRequestBytes` and `maxResponseBytes` limits; an optional `manifest` approval;
`enabled`; and a map of outgoing header names to opaque `headerRefs`. The default deadline is 30
seconds, the request cap is 256 KiB, and the reply cap is 256 KiB. `maxResponseBytes` may be raised
per registration up to 4 MiB. A manifest is either `null` or an object with a 64-character
lowercase SHA-256 `version` and a JSON `tools` array; `enabled: true` requires a non-null manifest.
Unknown fields and invalid values fail closed.

Each `headerRefs` value selects a secret in the owner-only sealed `target-headers.json` file. Its
shape is `{ "target-name": { "reference": { "iv": "...", "tag": "...", "data": "..." } } }`;
the `reference` is the opaque value from `headerRefs`, and the sealed object is written and opened
with the daemon key. A missing, removed, or unreadable reference makes the registration unavailable
and discovery makes zero target requests. Header values, URLs and ports stay in local host data and
never travel in a relay payload. The plugin only reads `targets.json`; the separate local command
workflow performs discovery, approval, enable/disable, and header-secret changes without echoing
secret values. A later tools/list mismatch is `manifest-drift` and remains unavailable until the
user approves again.

The platform pairing link grants its holder broad daemon control. This local configuration boundary
is defense-in-depth against accidental RPC misuse and secret exfiltration; it is not a guarantee
against a malicious paired peer.

### Local registration command

The package ships `paseo-cross-daemon-target`, a local command that is the only supported writer for
the registration file and sealed header store. It takes an isolated state directory and key file,
and supports `register`, `discover`, `approve`, `enable`, `disable`, `remove`, `status`, `unlock`, and
`header set|delete`.

To inspect the daemon's recorded relay compatibility state, run:

```bash
paseo-cross-daemon-target status --state-dir <plugin-data-dir>
```

`status` validates that `relay-status.json` is an owner-only regular file and prints it to stdout.
It exits `0` when `local.probe` is `"ok"` and every peer's `result` is `pass`, `pass-legacy`, or
`unreachable` (including when no peers exist), and exits `1` otherwise (including unrecognized peer
results). If no status file exists yet, it prints `no relay status recorded yet` and exits `1`.
Discovery contacts only `http` or `https` targets whose exact host is `localhost`, `127.0.0.1`,
or `[::1]`; userinfo, aliases such as `127.1`, wildcard addresses, and redirects are refused.
Approval compares the exact
manifest shown by discovery with a fresh discovery before pinning it. Header values are read from
stdin or a file descriptor and are never printed or accepted as command-line arguments.

For example, the following creates a disabled registration and then approves a manifest supplied by
the local discovery step:

```bash
paseo-cross-daemon-target register --state-dir ./state --name example-target --url http://127.0.0.1:43123/mcp
paseo-cross-daemon-target discover --state-dir ./state --name example-target > manifest.json
paseo-cross-daemon-target approve --state-dir ./state --name example-target --manifest-file manifest.json
```

The command writes owner-only files atomically and serializes concurrent updates. A dead process
does not cause automatic lock removal: the command reports a stale lock, and `unlock` removes it
only after verifying that the recorded PID is no longer running. Use `unlock` only after confirming
that no other CLI run is active. Each update also compares the on-disk snapshot it read before
renaming, and aborts with a retryable error if the state changed. A pairing-link holder has broad
daemon control as a platform limit; this local boundary is defense-in-depth.

#### Known limitations

This command is designed for one local user. Concurrent runs are serialized by a lock, but
simultaneous runs are not the supported workflow. Never run `unlock` while another run is active;
it can remove a live lock and lose an update. If a stale lock's PID has been reused, `unlock`
reports `state lock is active; wait for the CLI to exit`; after confirming that no run is active,
remove `.target-config.lock` manually from the state directory. A run waiting behind an empty or
unreadable lock reports `state is busy; retry after the other CLI exits`; if no run is active, use
`unlock`, or remove `.target-config.lock` manually if `unlock` refuses.

After adding the package with `paseo plugin add npm:paseo-cross-daemon` (or a release that includes
the target CLI), create a disabled
example registration in an isolated state directory:

```bash
paseo-cross-daemon-target register --state-dir ./target-state --name example-target --url http://127.0.0.1:43123/mcp
```

The command is the only writer of the two local files; the plugin only reads them. The example stays
disabled until discovery, approval and an explicit enable command complete.

This example is documentation only and is never contacted by the plugin. The registered relay
handler accepts only `mcp.tools/list` and `mcp.tools/call`; no plugin or relay RPC can create,
change, enable, re-pin, or read a registration URL or secret. The MCP SDK remains a
devDependency used only by the isolated test server; the plugin runtime uses the handwritten client.

## Remote MCP targets

On a caller daemon, the `remoteTargets` setting selects entries by peer name or server ID and
registration name. It contains names only; links, URLs, headers and secrets remain in the daemon's
local stores. The plugin proactively discovers each selected entry when it starts and whenever the
setting changes, before an agent launch normally needs it. Discovery uses only the read-only
`tools/list` operation and coalesces concurrent work per peer-target pair. It makes up to three
attempts total (two retries), with 100 ms then 500 ms backoff; 500 ms is the backoff cap. Each
launch also waits at most 10 seconds for discovery. If that launch bound expires, the discovery
continues in the background and persists a valid provider-approved manifest when it completes, so a
later launch can use the warm cache. A reachable peer refreshes the owner-only cached manifest; an
unreachable peer can reuse its last approved tools and schemas, with calls returning a typed
unavailable error until the peer returns. A first-time unreachable entry gets no server and a
visible warning that discovery failed and no server was injected.

Each injected server forwards `tools/list` and `tools/call` through the carrier with the manifest
version it was built from. Re-pinning, disabling or removing the provider registration invalidates
older servers, and a manifest mismatch fails closed. Switching the caller or provider off removes
new injection and refuses running proxy requests; a mutation already dispatched during switch-off is
reported as outcome-unknown. The receiver trusts pairing and relay password possession; it cannot
authenticate the originating caller separately.

## Loopback HTTP relay tunnel

For local HTTP or Streamable HTTP / SSE services that require per-request caller headers (such as
per-agent `Authorization` bearer tokens and `Mcp-Session-Id`) over the Paseo relay without SSH,
`cross-daemon` reads an optional owner-only (`0600`) configuration file at
`$PASEO_HOME/plugin-data/cross-daemon/tunnels.json`:

```json
{
  "version": 1,
  "enabled": true,
  "listeners": [
    {
      "name": "example-service",
      "enabled": true,
      "listenHost": "127.0.0.1",
      "listenPort": 13099,
      "peer": "srv_exampleTarget",
      "target": "example-service",
      "deadlineMs": 60000,
      "connectTimeoutMs": 10000,
      "maxRequestBytes": 8388608,
      "maxResponseBytes": 8388608
    }
  ],
  "routes": [
    {
      "name": "example-service",
      "enabled": true,
      "targetUrl": "http://127.0.0.1:13001",
      "allowedPeers": ["srv_exampleCaller"],
      "deadlineMs": 60000,
      "maxRequestBytes": 8388608,
      "maxResponseBytes": 8388608
    }
  ]
}
```

- **Loopback & allowlist boundaries**: `listenHost` only accepts `127.0.0.1` or `::1` (wildcard
  addresses such as `0.0.0.0` are rejected). Each route on the receiving daemon only accepts
  loopback `targetUrl`s without query/fragment, resolves paths without authority changes or prefix
  escapes, and forwards only when `callerServerId` is in `allowedPeers` and inbound-allowed by
  `peerAccess`. Because `@getpaseo/plugin`'s `PluginHandlerContext` does not expose an
  authenticated caller identity, `callerServerId` is self-asserted in the RPC input; the
  cross-daemon pairing link and relay password possession remain the transport trust boundary.
- **Deadlines**: Single non-streamed RPC calls are subject to `@getpaseo/client`'s 60 s
  `invokePluginRpc` ceiling; streamed responses (promoted after the initial threshold) can span
  multiple pull RPCs up to the 120 s `deadlineMs` schema maximum.
- **Off switch**: Setting `"enabled": false` in `tunnels.json` (or switching `cross-daemon` off in
  settings) immediately closes active tunnel listeners and refuses forwarding without affecting other
  `cross-daemon` tools or relay targets. When `tunnels.json` is absent, no listeners or tunnel
  connections are created.
- **Mixed-version compatibility**: Uses only Paseo `>= 0.19.1` `DaemonClient.invokePluginRpc` JSON
  RPCs and the `carrier.hello` capability gate (supporting `0.19.1` through `0.22.4+` under
  `policy: "capability"`), without requiring newer `pluginSubscriptions` features.
- **Secrets**: `Authorization` values and payloads are never written to logs, plugin data files, or
  command arguments.

## License

MIT.
