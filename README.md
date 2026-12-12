# Max's Paseo plugins

[Paseo](https://paseo.sh) plugins, one per folder. Each folder is a self-contained plugin with its
own `package.json`, tests and README.

| Plugin | What it does |
| --- | --- |
| [beam](beam/) | Mirrors a workspace's working tree onto your main checkout, so a running dev environment shows its changes. |
| [completion-beacon](completion-beacon/) | Notifies a parent agent when a child turn settles without a daemon finish notice or explicit report. |
| [crew-flows](crew-flows/) | Shows each repo's crew-flows workflow, its agent roles, and the teams running now. |
| [cross-daemon](cross-daemon/) | Lets agents on different Paseo daemons list and message each other, without interrupting a working agent. |
| [fold-crew-updates](fold-crew-updates/) | Folds every message you did not write, such as agent notifications and cross-daemon messages, into one closed row in an agent chat. |
| [repo-notes](repo-notes/) | Gives every agent your own notes for its repo, kept out of the repo and synced across daemons. |
| [usage-pacer](usage-pacer/) | Paces Claude and Codex subscription usage and stops agents over the limit, checked when any agent starts a turn and every 3 minutes. On npm as `paseo-usage-pacer`. |
| [telegram-bridge](telegram-bridge/) | Lets you talk to one Paseo agent from a Telegram chat, with photos and files both ways. |

## Install

Append the plugin's folder to the repo URL:

```bash
paseo plugin install https://github.com/maxwell-01/maxs-paseo-plugins.git:<folder>
```

## License

MIT. See [LICENSE](LICENSE).
