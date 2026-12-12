# Completion Beacon

A [Paseo](https://paseo.sh) server plugin that notifies a parent agent when a child agent's turn settles without a daemon finish notice or an explicit `send_agent_prompt` report.

Requires **Paseo 0.19.1 or newer**.

## What it solves

Paseo's native finish subscriptions watch a child turn and deliver `agent_finished` / `agent_errored` / `agent_closed` to its parent. Certain turn shapes can still settle silently—for example, a follow-up turn scheduled after the original watch ended (such as a heartbeat-woken turn or an unwatched follow-up after an interim report).

Completion Beacon observes `agent.turn.after` on child agents (those with `paseo.parent-agent-id`), waits a short settle window so Paseo's native finish-subscription delivery completes first, checks that the child has no queued messages or active background work, dedupes against the parent's queue and timeline as well as trailing `send_agent_prompt` calls, and enqueues a `[completion-beacon]` message to the parent using `activeTurnBehavior: "queue"`.

## Safety guards

- **Archived parents**: never sends to an archived parent (`archivedAt !== null`), avoiding Paseo's default unarchive-on-send behavior.
- **Settle-window dedupe**: waits `settleDelayMs` (default `2500` ms) before inspecting `parent.queue`, `parent.timeline`, and the child's trailing `send_agent_prompt` calls.
- **Cascade prevention**: skips child turns triggered solely by a `[completion-beacon]` notice unless `propagateBeaconTurns` is enabled.
- **Cycle and depth guard**: rejects self-parenting, ancestor cycles, and parent chains deeper than `maxParentDepth` (default `8`).
- **Cooldown and consecutive cap**: rate-limits rapid repeats per `(parent, child)` pair (`pairCooldownMs`, default `5000` ms) and caps consecutive beacons without non-beacon parent activity (`3`).
- **Opt-out label**: skips any child whose `labels[optOutLabelKey]` equals `"off"` (default key: `paseo.completion-beacon`).

## Settings

Configured under host plugin settings (`completion-beacon`):

| Setting | Default | Description |
| --- | --- | --- |
| `enabled` | `true` | Enable or disable beacon delivery without uninstalling. |
| `settleDelayMs` | `2500` | Wait duration (`500`–`15000` ms) after turn end before checking coverage. |
| `notifyOnOutcomes` | `["completed", "failed"]` | Child turn outcomes that trigger a settle check. |
| `optOutLabelKey` | `"paseo.completion-beacon"` | Child agent label key; value `"off"` disables beacons for that child. |
| `propagateBeaconTurns` | `false` | Whether turns triggered solely by a beacon can emit another beacon upward. |
| `maxParentDepth` | `8` | Maximum ancestor hops (`1`–`16`) allowed by the cycle/depth guard. |
| `pairCooldownMs` | `5000` | Minimum interval (`0`–`60000` ms) between beacons for the same `(parent, child)` pair. |
| `maxResponseChars` | `4000` | Maximum characters of the child's last assistant message included in a beacon (`200`–`16000`). |
| `remoteParentDelivery` | `true` | Route beacons to remote parents when `paseo.parent-server-id` points to a connected online host. |

## Known limitations

- **Settle-window vs. late daemon delivery**: Because server plugins cannot read Paseo's internal `finish-subscriptions` state, Completion Beacon waits `settleDelayMs` (default `2500` ms) before deduping. If daemon delivery or remote host reconnect retry takes longer than `settleDelayMs`, the beacon may send before the daemon notice lands and double-notify.
- **Late-dispatched prior-turn notices**: Parent timeline entry timestamps reflect dispatch time rather than child turn-end time. Notice `callId`s that already deduped an earlier settled turn are tracked so they do not suppress later turns; however, if a child immediately starts Turn 2 before Turn 1's settle probe runs and finishes Turn 2 within `2000` ms of Turn 1's dispatched notice, Turn 1's notice can still match the lookback window.
- **Provider `send_agent_prompt` detail shapes**: Trailing `send_agent_prompt` dedupe reads `input.agentId` from `detail.type === "unknown"`. If a provider omits `agentId` or uses a different detail shape, the call is conservatively treated as targeting the parent.

## Development

```bash
npm ci --ignore-scripts
npm run typecheck
npm test
```

## License

MIT.
