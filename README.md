# ARK Gateway for Core v3

One snapshot and one live stream of an ARK Core v3 chain, so explorers and wallets don't have to poll.
For Mainsail, see the [mainsail branch](https://github.com/geopsllc/ark-gateway/tree/mainsail).

- The node's webhooks say when there is a block, polling covers what they miss, and all data is read from the node's own API.
- Blocks and transactions look as they do in that API; transactions also have their block's `height`.
- The last 30 days are kept in SQLite; older history stays with the public API.
- It holds no keys and cannot send transactions.

## API

| Path | What |
|---|---|
| `/v1/snapshot` | Newest blocks and transactions, round, top 100 validators, missed turns of 24 h as `[height, slot, ms, public key]` |
| `/v1/stream?since=<position>` | Server-sent events after the snapshot's `position` |
| `/v1/validators` | All validators by rank; `rank` is 0 once resigned |
| `/v1/blocks?before=&limit=&proposer=` | Blocks, newest first; `proposer` is a public key |
| `/v1/blocks/<height or id>` | One block with its transactions |
| `/v1/transactions?before=&limit=&address=` | Transactions, newest first |
| `/v1/transactions/<id>` | One transaction |
| `/v1/missed?days=30` | Missed turns per validator (public key) |
| `/v1/health` | 503 when starting or over 90 s behind |

`voters` counts wallets with at least 1 ARK, for the top 100 (null otherwise); it can trail by a quarter of an hour.

Lists give `next` (pass it as `before`) and `from`, the oldest block kept.

| Event | Data |
|---|---|
| `block` | The new block, its transactions, who missed before it, the supply |
| `round` | The running round: `number`, `start` height, and its validators' public keys; slot n is the turn of `validators[n % 51]` |
| `votes` | Validators whose votes, voters or rank changed |
| `validators` | Validators that are new or renamed, with the snapshot's fields |
| `reset` | Your position is unknown, or the chain forked: read the snapshot again, then reconnect |

A page can hold fewer rows than `limit` when they are large; go on until `next` is null. 503 means busy or too many streams (100 in all, 10 per visitor).
Clients should go to the public API when the newest block is over 24 s old or a stream is refused.

## Install

On x86_64 Ubuntu 22.04 or newer, next to an ARK Core v3 node:

```bash
curl -fsSL https://raw.githubusercontent.com/geopsllc/ark-gateway/corev3/install.sh | sudo bash
```

To check where a download was built: `gh attestation verify ark-gateway-linux-x86_64.tar.gz --repo geopsllc/ark-gateway`.

The installer installs the newest release as a service and starts it. Run it again to update; config and data are kept, and an update that does not get healthy is undone.

The node's API and webhooks must answer on 127.0.0.1 (ports 4003 and 4004), and its API must not limit 127.0.0.1:

```text
CORE_API_RATE_LIMIT_DISABLED=true
CORE_WEBHOOKS_ENABLED=true
```

The gateway listens on 127.0.0.1:8470; put a reverse proxy in front of it. For Apache, fill in [site.example.conf](deploy/site.example.conf) and add `-s -- --site FILE` after `bash`.

## Commands

```text
ark-gateway status [--json]         health, node, history and streams (--json for monitoring)
ark-gateway start | stop | restart  control the service
ark-gateway logs [-f] [-n 50]       the service log
ark-gateway update                  install the newest release
ark-gateway update --check [--json] only say whether there is one
```

They work from any folder and ask for sudo only when needed. The config is `/etc/ark-gateway.toml`; restart after a change.

`status` exits with 1 when the gateway is down or behind. `status --json` always prints the whole report:

| Field | What |
|---|---|
| `ok`, `problems` | Whether it serves current data, and what needs a look, one line each |
| `version`, `installed` | Running and installed version |
| `service` | `state`, `started`, `restarts`, `memory_bytes` |
| `block` | `number`, `age_s`, `lag_ms` (block time to arrival), `round` |
| `node` | `ok`, `block` |
| `source` | `last` (webhook, poll or catch-up), `webhooks` (configured), blocks `pushed` and `polled` |
| `history` | `from`, `since`, `keep_days`, `db_bytes` |
| `streams` | `open`, `peak`, `max` |
| `recent` | The newest five blocks |

Times are Unix milliseconds; unknown values are null.

## Build

```bash
cargo run --release -- run gateway.example.toml
```

`tools/build-linux.sh` builds for x86_64 Linux into `dist/`; install that with `sudo ./install.sh --from dist`.
`tools/verify.py` compares a running gateway with a node's API. `tools/fake-node.py` stands in for the node, with lost webhooks and forks.
A tag like `core-v0.1.0` builds and publishes a release.

## License

MIT
