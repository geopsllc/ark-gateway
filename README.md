# ARK Gateway

One snapshot and one live stream of the ARK Mainsail testnet, so explorers and wallets don't have to poll.

- Blocks come from the node's webhooks; its JSON-RPC covers whatever they miss.
- The last 30 days are kept in SQLite; older history stays with the public API.
- It holds no keys and cannot send transactions.

## API

| Path | What |
|---|---|
| `/v1/snapshot` | Newest blocks and transactions, round, validators, missed turns of 24 h; `genesisHash` changes when the testnet is reset |
| `/v1/stream?since=<position>` | Server-sent events after the snapshot's `position` |
| `/v1/blocks?before=&limit=&proposer=` | Blocks, newest first |
| `/v1/blocks/<number or hash>` | One block with its transactions |
| `/v1/transactions?before=&limit=&address=` | Transactions, newest first |
| `/v1/transactions/<hash>` | One transaction |
| `/v1/missed?days=30` | Missed turns per validator |
| `/v1/health` | 503 when starting or over 90 s behind |

Lists give `next` (pass it as `before`) and `from`, the oldest block kept.

| Event | Data |
|---|---|
| `block` | The new block, its transactions, who missed before it, the supply |
| `fix` | The same, for a block sent earlier with an estimated round or time |
| `round` | The next round's validators in turn order |
| `votes` | Validators whose votes, voters or rank changed |
| `reset` | Your position is unknown: read the snapshot again, then reconnect |

Clients should go to the public API when the newest block is over 24 s old or a stream is refused.

## Run

```bash
cargo run --release -- gateway.example.toml
```

`tools/verify.py` compares a running gateway with the public API. `tools/fake-node.py` stands in for the node's webhooks.

## Install

`tools/build-linux.sh` builds `dist/ark-gateway`. Copy it with `deploy/` to the server and run `sudo ./install.sh` there.
For an Apache site, first copy `site.example.conf` to `<name>.conf` in the same folder and put your host name in it.
The node needs these settings and a restart:

```text
MAINSAIL_WEBHOOKS_ENABLED=true
MAINSAIL_WEBHOOKS_HOST=127.0.0.1
MAINSAIL_API_EVM_RATE_LIMIT_WHITELIST=127.0.0.1
```

## License

MIT
