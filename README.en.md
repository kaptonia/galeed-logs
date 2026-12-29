# galeed-logs

[中文](README.md)

galeed-logs is the log index shared by the Galeed, Zikaron and Eravon apps. It keeps the on-chain logs those apps read in a local database and answers an `eth_getLogs` over the whole history in one request.

Anyone can run a copy on a server or on their own computer and add its address to the apps' endpoint lists. When several unrelated people each run one, the apps get several sources to compare for wide log reads.

## Public instance

`logs.galeed.xyz` is a copy run by the maintainers of this project, free and open, no token needed:

| Chain | Address |
|---|---|
| Ethereum mainnet | `https://logs.galeed.xyz/mainnet` |
| OP mainnet | `https://logs.galeed.xyz/optimism` |
| Base | `https://logs.galeed.xyz/base` |
| Sepolia | `https://logs.galeed.xyz/sepolia` |
| OP Sepolia | `https://logs.galeed.xyz/op-sepolia` |
| Base Sepolia | `https://logs.galeed.xyz/base-sepolia` |

In each app's network settings, add the matching address to every chain's endpoint list and keep the public nodes already there. Web pages can query it directly too: every answer of the public interface may be read by a page of any origin.

The service status, connection addresses and coverage are shown at [logs.galeed.xyz](https://logs.galeed.xyz). A service you run yourself has the same page at its root path.

## How it works

### The problem

Many reads in the three apps run from a contract's deploy block to the head: a judge's whole ledger, every record of a key, every order of a seller. Public nodes answer one to ten thousand blocks per call, and on Sepolia such a stretch is hundreds of thousands of blocks, so the apps cut it into tens or hundreds of calls. One rate limit or one pruned stretch of history and the whole read fails.

galeed-logs collects these apps' logs ahead of time. A whole-history read becomes one indexed database lookup, answered in milliseconds; public nodes are left with the one job they always do, answering a short stretch of new blocks.

### What it collects

The rules live in [`rules/galeed.toml`](rules/galeed.toml) and are compiled into the binary. Four kinds:

- **Fixed contracts:** registries, succession book, board, panel books, standard contracts and the like on each chain. All their logs, from the deploy block.
- **Event signatures:** `Anchored`, `Seated`, `Opened`, `Posted` and others, whoever emits them, from the chain's earliest deploy block. These answer the queries the apps make without an address, such as finding orders by a seller's key. `Paid` is one of them: a public split emits it for each part it pays out, and the apps sum it by split address. The cross-chain moves the wallets follow are here too: `ETHDepositInitiated` and `ERC20DepositInitiated` on L1 bridges, CCTP `DepositForBurn`, and `MessagePassed` and `WithdrawalInitiated` on L2.
- **Code classes:** an emitter of one of those events whose runtime code hash is in a class (Eravon orders, Miknah agreements, Chelek companies with their wallets and trade books, company contracts of the first generation) becomes a member of the class, and all its logs can be read by its address. New orders need no registration; their first log brings them in: `Opened` for an order that opens, `Refunded` for one paid for and refunded without opening. When a rule gains such an event, the logs already stored are gone through again. Between its deployment and its first log a contract is known by being asked about: when a query names an address the index does not know, the service reads its code, and if it is of such a class takes it in and answers from the database, with nothing if it emitted nothing yet. Addresses that are something else are remembered and not read again; a query may cause 64 reads at most, and a chain 600 a minute. When a class lists every event its code can emit (23 each for Eravon orders and Miknah agreements), those events are collected by signature and a query by a member's address is answered from them; the follower carries no member addresses, so each round is one request however many orders there are. Members of a class without that list (company contracts of the first generation) are followed by address from their birth block.
- **Mentions:** logs of an event whose topic at a given position holds the address of a code-class contract, whoever emits them. Two kinds today: a token `Transfer` into an Eravon order instance, and one into or out of a Miknah agreement, in any token. For orders: an instance's address is fixed by its order before it is deployed, and payment arrives first, a few blocks ahead, so each instance's inflows are kept from a day before its birth: a fixed amount of backfill per order, whatever the chain's length or the number of orders. When an app reads from earlier and names the token, the index checks the address's code and token balance at the block before that day: with no code, nothing could have moved tokens out of it, so a zero balance shows that none arrived earlier, and the query is answered from the database. Mentions are brought to the head every 30 seconds, and at once when a query needs them. Once an order is closed only what leaves it counts, so an instance that emits `Closed` leaves inflow tracking: its inflows are kept up to that block, and a query reaching past it is forwarded upstream. Miknah agreements work the same way, with what comes in and what goes out each kept from an hour before birth up to the `Closed` block. Tracking costs depend only on how many orders and agreements are open at once.

An `eth_getLogs` is answered from the database when every address in the filter is collected and covered up to `toBlock`, or when every event signature in the filter is collected and `fromBlock` is not before the start block, or when every address the filter gives at a mentioned position is collected and `fromBlock` is not before that address's start, or the earlier stretch has been shown empty by the balance check above. Other queries (a token `Transfer` to some other address, say) are forwarded to upstream nodes, at most 200,000 blocks per request; a node's answer counts only once it has reached the last block asked for, and when none has, the query gets an error. A wider one is refused, and `data.addresses` in the error lists the addresses in the filter that are not collected; without them the rest can be answered from the database.

### Storage and queries

Everything sits in one SQLite file in WAL mode, with one writer and a pool of readers. Logs are stored as raw bytes with eight indexes covering the shapes the apps ask: by address, by address and event, by event and one subject. Every query names its index with `INDEXED BY`; without statistics SQLite's planner scans this table whole. A query by one subject stays in milliseconds with millions of rows.

Logs come back byte-identical to geth: lowercase addresses and hashes, quantities without leading zeros, ordered by (block number, log index), with `removed: false`, and `blockTimestamp` when the upstream gave one. Batches are answered item by item.

### Following the head and backfilling

- **Following:** one loop per chain asks the upstream for the newest block, every 0.5 s on Base and Base Sepolia, every second on the other L2s and every 4 s on mainnet and Sepolia, and stores the collected logs in the new blocks. A call at the head that gets no answer within 1 s moves to the next upstream. When the head stalls for two poll intervals (at least a second), and every 10 seconds, all of the chain's upstreams are asked for their newest block. On a stall, if the current upstream has nothing newer and another one is ahead, following moves to the upstream with the newest block; on the 10-second check it moves when the current upstream has still not reached the block another reported at the previous check. Stale numbers, slow answers and silence are all handled this way, and the other upstreams' quota is left alone while all is well. A node that answered with a rate limit is left alone for 5 s, doubled each time the limit comes back within a minute of the last rest, up to a minute; one that answers 402 (quota used up) for 10 minutes. While all the others rest, the follower asks a standby upstream at most once every 3 s and takes in every block since at once; with none to ask, it tries the one due first each second. When behind, it advances at most 1,000 blocks at a time and stores each step, so a rate limit costs only the current step. Every round checks the new block's parent hash against the stored head; on a mismatch it treats it as a reorg, rolls back to the last finalized block and fetches again. If the finalized block itself no longer matches, following stops and an alarm goes out.
- **Backfill:** on first start, after a rule is added, or when a contract is newly recognised, each entry is filled from its own start up to the head. Lagging entries are merged into shared requests, cut to the span the upstream accepts, and halved when the upstream refuses the span or cannot answer a wide one within 3 s. Rate limits, failures, and narrow spans of up to 100 blocks still unanswered after 3 s move to the next upstream. When every upstream refuses, what was read so far is stored and the next attempt resumes there. A long stretch (over 1,000 blocks) waits for resting nodes and leaves the standby ones alone. Backfill runs beside the follower, which waits only for the last stretch of under 100 blocks before the head, so neither the length of a backfill nor the span a node accepts holds the head back.
- **Fresh tail:** when a query's `toBlock` is above the indexed head, the service runs a round first and waits up to 5 seconds; if it still cannot reach the block it answers `header not found`, as geth does for blocks not yet produced.

### Logs only

The service answers `eth_getLogs`, `eth_blockNumber` and `eth_chainId`; every other method gets error `-32601`. The three apps tell sources apart by address and need two to agree byte for byte. If the service relayed contract state, receipts or transactions for a public node, that node's answer would count twice. Those requests keep going to the public nodes in the endpoint lists. The service answers raw logs for the question asked and offers no summaries by emitter or count.

### Trust and its limits

Each stretch of history comes from one upstream and is shape-checked before storing: every log has its 8 compared fields well formed, lies inside the asked range, matches the asked addresses or signatures, and has a unique index within its block; a failing segment is dropped and fetched from another upstream. On chains with two or more upstreams, ten minutes after start and every 6 hours from then on, an upstream the service is not following reads the newly finalized stretch again and compares it log by log. A node sometimes names a new block before it has that block's logs, and answers that there are none; a log missing from the database is added once a second regular upstream shows the same one. Any other difference raises an alarm, and stored logs are never rewritten. It compares at most 5,000 blocks at a time, asks the upstream that accepts the widest span first, and records each compared span, so a refusal or a restart resumes where it stopped; `checked` in `/health` shows how far it got.

In the three apps logs mostly serve as an index, pointing at which contract and which transaction to look at; contract contents are read from public nodes and compared. For contracts that only emit events and keep no state (the Galeed and Zikaron registries), a log an upstream leaves out while answering in the right shape has nothing to be checked against. Several services run by different people, all in the apps' endpoint lists, turn this layer into a comparison as well.

## Usage

### On your computer

Needs Rust 1.80 or newer.

```sh
git clone https://github.com/kaptonia/galeed-logs
cd galeed-logs
cargo build --release
cp config.example.toml config.toml      # set data_dir to a local directory
./target/release/galeed-logs check       # validate the config, ask each upstream for its head
./target/release/galeed-logs run
```

On first start it follows each chain from the current head and backfills history in the background. With public nodes the six chains took about half an hour. Watch `http://127.0.0.1:8545/health`; `backfilling` at 0 on every chain means done.

Then in each app's network settings add `http://127.0.0.1:8545/<chain name>` to the chain's endpoint list, for example `http://127.0.0.1:8545/sepolia`. Names and ids are interchangeable: `mainnet` (1), `optimism` (10), `base` (8453), `sepolia` (11155111), `op-sepolia` (11155420), `base-sepolia` (84532).

### On a server

Ubuntu 24.04 as the example. One core, 4 GB of memory and a 50 GB disk are enough to start.

**1. Build** on the server, or build `x86_64-unknown-linux-gnu` elsewhere and copy it over:

```sh
curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
. "$HOME/.cargo/env"
sudo apt-get install -y build-essential pkg-config
git clone https://github.com/kaptonia/galeed-logs && cd galeed-logs
cargo build --release
```

**2. Install.**

```sh
sudo sh deploy/install.sh target/release/galeed-logs
```

The script creates the system user `galeed-logs`, puts the config in `/etc/galeed-logs/config.toml`, secrets in `/etc/galeed-logs/galeed-logs.env` (mode 0600), data in `/var/lib/galeed-logs`, installs the systemd unit and starts it. Running it again upgrades: new binary, restart, config untouched. Read its log with `journalctl -u galeed-logs -f`.

**3. Expose it.** The service listens on `127.0.0.1` by default. Two ways out:

- **Cloudflare Tunnel:** the server dials out, no inbound ports, no exposed origin IP, certificates handled by Cloudflare. With `cloudflared` installed on the server:

  ```sh
  cloudflared tunnel login                     # authorise your domain in the browser
  cloudflared tunnel create galeed-logs
  cloudflared tunnel route dns galeed-logs logs.example.com
  ```

  Then write `/etc/cloudflared/config.yml`:

  ```yaml
  tunnel: <tunnel id>
  credentials-file: /etc/cloudflared/<tunnel id>.json
  ingress:
    - hostname: logs.example.com
      service: http://127.0.0.1:8545
    - service: http_status:404
  ```

  Copy `~/.cloudflared/<tunnel id>.json` to `/etc/cloudflared/` and run `sudo cloudflared service install`. Per-IP rate limits go in Cloudflare's WAF.

- **Caddy:** automatic HTTPS. Open ports 80 and 443, and in `/etc/caddy/Caddyfile`:

  ```
  logs.example.com {
      encode gzip
      reverse_proxy 127.0.0.1:8545
  }
  ```

`/health` can be public; it holds no tokens or addresses. The admin interface listens on `127.0.0.1:8546` only; use it over SSH.

**4. Access tokens (optional).** With `tokens` empty the address is `https://logs.example.com/<chain name>`. With tokens it becomes `https://logs.example.com/<token>/<chain name>` and requests without one get 404. Keep the token in the environment file and write `tokens = ["env:GALEED_LOGS_TOKEN"]`.

## Configuration

Everything is explained in [`config.example.toml`](config.example.toml). The essentials:

- **Upstreams:** each chain lists its upstream nodes in order of preference; three or more are advised, and the service follows whichever reports the newest block. A keyed node with a small quota can be marked `standby = true`: it is asked only in a round where all the others failed, never checked for its head, and never kept as the current upstream; with `reconcile_calls = 5000` the 6-hourly comparison may turn to it once the others have refused, for at most that many calls a UTC day, and without it the comparison never asks it. Backfill reads from the start block, so the first upstreams must keep full history; nodes that keep only recent blocks go last and serve to follow the head. `max_blocks` is the span a node answers in one call; the service halves it on refusal, so a rough value is fine.
- **Secrets:** any string written `env:NAME` is read from that environment variable. Tokens, bucket keys, webhook URLs and upstream URLs with keys all go this way, with values in the environment file.
- **Rules:** `rules = "builtin"` uses the rules compiled into the binary. To change them, point `rules` at your own file and run `systemctl reload galeed-logs`; new contracts and events are backfilled. Upstream and listener changes need a restart.
- **Commands:** `galeed-logs check` validates the config and asks each upstream; `galeed-logs rules` prints the rules in force on each chain.

## Backup and restore

With `[backup]` set, the service takes a snapshot daily at the given UTC time:

1. `VACUUM INTO` writes a consistent copy, compressed with zstd;
2. `data_dir/backup/` keeps only the newest one;
3. with `[backup.s3]` it is uploaded to S3-compatible storage (Cloudflare R2, Backblaze B2, MinIO, AWS S3), which keeps the newest 7 daily and 12 weekly (Sunday) snapshots and deletes the rest.

The snapshot runs at low priority; at night it rarely meets a query. Take one now with `curl -X POST 127.0.0.1:8546/admin/backup`.

**Restore:** stop the service, decompress the snapshot to `data_dir/galeed-logs.db`, start it. The follower catches up from the snapshot's head; less than a day of blocks, which public nodes still hold.

```sh
sudo systemctl stop galeed-logs
zstd -d galeed-logs-2026-12-15-daily.db.zst -o /var/lib/galeed-logs/galeed-logs.db
sudo chown galeed-logs: /var/lib/galeed-logs/galeed-logs.db
sudo systemctl start galeed-logs
```

## Alarms

With `[alarm]` set, these conditions send a JSON POST (`{"text": …, "content": …}`, accepted by Slack and Discord webhooks and Telegram `sendMessage?chat_id=` URLs), each at most once an hour:

- a chain's newest indexed block is older than `lag_seconds`, whatever stopped it;
- a chain's finalized block no longer matches the upstream and following has stopped;
- a chain has a single upstream;
- the data disk is fuller than `disk_percent`;
- more than 100 wide queries outside the index were refused in an hour;
- the 6-hourly reconciliation differs from another upstream and the difference could not be filled in, or no stretch could be compared for a whole day;
- the daily backup failed.

A dead service cannot report itself; point an external probe (UptimeRobot, say) at `/health` every minute. It answers 503 when a chain has stopped or lags.

## Admin interface

On `127.0.0.1:8546` only:

| Request | Use |
|---|---|
| `GET /admin/watch?chain=<id>` | Contracts, event signatures and mentions collected on the chain, how far each is covered, and the log count |
| `POST /admin/watch` `{"chain":1,"address":"0x…","from":123,"label":"…"}` | Add a contract, backfilled from block `from` |
| `POST /admin/watch` `{"chain":1,"signature":"Event(address,uint256)"}` | Add an event signature, backfilled from the start block |
| `GET /admin/calls?days=<n>` | Calls made to each upstream by UTC day, chain and purpose, and how many met a rate limit; today by default, at most a minute behind, kept 30 days. Purposes: `follow`, `backfill`, `mentions`, `code`, `proof` (no earlier transfer), `compare`, `forward`, `heads` |
| `POST /admin/backup` | Take a snapshot now |
| `POST /admin/explain` `{"chain":1,"filter":{…}}` | Show the query plan for a filter, to check which index it uses |

## Checking

[`tools/compare.py`](tools/compare.py) checks the service against an upstream node log by log: every collected contract is read from its deploy block to the head, in one request from the service and in segments from the upstream, and the 8 compared fields must match byte for byte; then it builds address-less subject queries from the stored logs and compares those the same way.

```sh
python3 tools/compare.py --service http://127.0.0.1:8545/sepolia \
  --upstream https://rpc.sepolia.ethpandaops.io --admin http://127.0.0.1:8546 --chain 11155111
```

## Resources

Each log takes about 2.1 KB with its eight indexes. The six chains hold about twenty thousand logs. An Eravon order brings about 15 logs; a thousand orders a day add about 30 MB. A server with one core, 4 GB and 50 GB holds about 8 million logs.

## License

MIT, see [`LICENSE`](LICENSE).
