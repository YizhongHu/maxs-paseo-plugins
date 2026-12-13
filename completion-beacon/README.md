# Completion Beacon

A [Paseo](https://paseo.sh) server plugin that notifies a parent agent when a child agent's turn settles without a daemon finish notice or an explicit `send_agent_prompt` report, **gated fail-closed** so beacons fire only for `(parent, child)` pairs with an observed finish subscription or an explicit opt-in label.

Requires **Paseo 0.19.1 or newer**.

## What it solves

Paseo's native finish subscriptions watch a child turn and deliver `agent_finished` / `agent_errored` / `agent_closed` to its parent. Certain turn shapes can still settle silently—for example, a follow-up turn scheduled after the original watch ended (such as a heartbeat-woken turn or an unwatched follow-up after an interim report).

Completion Beacon observes `agent.turn.before` and `agent.turn.after` on child agents (those with `paseo.parent-agent-id`):

1. **Subscription gate (fail-closed)**: in the default `"subscribed"` mode, Completion Beacon reads local finish subscriptions from `<PASEO_HOME>/finish-subscriptions.json` at plugin startup, `agent.turn.before`, and pre-settle `agent.turn.after`, plus genuine daemon finish notifications observed during dedupe. Matching `(parentId, childId)` subscriptions are latched in memory and persisted in `child.metadata["completion-beacon.subscribedParentId"]` so the latch survives plugin reloads and daemon restarts. Children created with `notifyOnFinish: false` (or whose parent never subscribed) are skipped immediately without arming a settle timer or probing the parent.
2. **Label overrides**: `labels[optOutLabelKey]` (default key `paseo.completion-beacon`) supports `"off"` (always suppresses, even if subscribed) and `"on"` (explicit opt-in, including cross-host remote children without a local subscription file entry).
3. **Settle-window dedupe & delivery**: for gated children, waits `settleDelayMs` (default `2500` ms) so Paseo's native finish-subscription delivery completes first, checks that the child has no queued messages or active background work, dedupes sequentially against the parent's queue and timeline as well as trailing `send_agent_prompt` calls, and enqueues a `[completion-beacon]` message to the parent using `activeTurnBehavior: "queue"`.

## Safety guards

- **Fail-closed subscription gate**: never sends for unsubscribed children or `notifyOnFinish: false` children unless explicitly opted in with `labels[optOutLabelKey] = "on"`. Missing, unreadable, or malformed `finish-subscriptions.json` logs a warning once and fails closed.
- **Archived parents**: never sends to an archived parent (`archivedAt !== null`), re-checking immediately before send to avoid Paseo's default unarchive-on-send behavior.
- **Settle-window dedupe**: waits `settleDelayMs` (default `2500` ms) before inspecting `parent.queue`, `parent.timeline`, and the child's trailing `send_agent_prompt` calls.
- **Cascade prevention**: skips child turns triggered solely by a `[completion-beacon]` notice unless `propagateBeaconTurns` is enabled.
- **Cycle and depth guard**: rejects self-parenting, ancestor cycles, and parent chains deeper than `maxParentDepth` (default `8`).
- **Cooldown and consecutive cap**: rate-limits rapid repeats per `(parent, child)` pair (`pairCooldownMs`, default `5000` ms) and caps consecutive beacons without non-beacon parent activity (`3`).
- **Label override**: skips any child whose `labels[optOutLabelKey]` equals `"off"`, and allows `"on"` (default key: `paseo.completion-beacon`).

## Settings

Configured under host plugin settings (`completion-beacon`):

| Setting | Default | Description |
| --- | --- | --- |
| `enabled` | `true` | Enable or disable beacon delivery without uninstalling. |
| `subscriptionGate` | `"subscribed"` | `"subscribed"` requires an observed `(parent, child)` finish subscription or `"on"` label; `"label-only"` disables reading `finish-subscriptions.json` and requires `"on"`. |
| `settleDelayMs` | `2500` | Wait duration (`500`–`15000` ms) after turn end before checking coverage. |
| `notifyOnOutcomes` | `["completed", "failed"]` | Child turn outcomes that trigger a settle check. |
| `optOutLabelKey` | `"paseo.completion-beacon"` | Child agent label key; `"off"` always suppresses beacons and `"on"` explicitly opts in. |
| `propagateBeaconTurns` | `false` | Whether turns triggered solely by a beacon can emit another beacon upward. |
| `maxParentDepth` | `8` | Maximum ancestor hops (`1`–`16`) allowed by the cycle/depth guard. |
| `pairCooldownMs` | `5000` | Minimum interval (`0`–`60000` ms) between beacons for the same `(parent, child)` pair. |
| `maxResponseChars` | `4000` | Maximum characters of the child's last assistant message included in a beacon (`200`–`16000`). |
| `remoteParentDelivery` | `true` | Route beacons to remote parents when `paseo.parent-server-id` points to a connected online host. |

## Known limitations

- **Private daemon file dependency**: in `"subscribed"` mode, Completion Beacon reads `<PASEO_HOME>/finish-subscriptions.json` (an internal Paseo storage file, verified against Paseo `0.19.1`). If a future Paseo version moves or changes that store, the reader fails closed (silent) and `subscriptionGate` can be switched to `"label-only"`.
- **Paseo version coverage**: behavior on Paseo versions other than `0.19.1` is unverified.
- **Pre-existing unwatched children**: enabling the plugin does not retroactively detect subscriptions whose Turn 1 finished before the plugin was running (they stay silent unless opted in with `"on"`).
- **Cross-host remote children**: a remote child's host does not receive the parent host's `finish-subscriptions.json` entry. Remote parents are probed in `observeOnly` mode on Turn 1 to latch genuine daemon finish notifications for later turns; if Turn 1 suppresses its daemon notice before the plugin observes it, set `paseo.completion-beacon: "on"` on the child.
- **Settle-window vs. late daemon delivery**: if daemon delivery or remote host reconnect retry takes longer than `settleDelayMs`, the beacon may send before the daemon notice lands and double-notify.
- **Late-dispatched prior-turn notices**: notice `callId`s that already deduped an earlier settled turn are tracked so they do not suppress later turns; however, if a child immediately starts Turn 2 before Turn 1's settle probe runs and finishes Turn 2 within `2000` ms of Turn 1's dispatched notice, Turn 1's notice can still match the lookback window.
- **Provider `send_agent_prompt` detail shapes**: trailing `send_agent_prompt` dedupe reads `input.agentId` from `detail.type === "unknown"`. If a provider omits `agentId` or uses a different detail shape, the call is conservatively treated as targeting the parent.

## Development

```bash
npm ci --ignore-scripts
npm run typecheck
npm test
```

## License

MIT.
