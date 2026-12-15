# Statement Store Latency Benchmark

CLI tools for benchmarking statement store latency at scale. The ring-topology binary
(`statement-latency-bench`) measures aggregate cohort latency; the per-node binary
(`statement-ops-bench`) measures individual RPC operations on specific nodes.

This crate produces four binaries:
- **`setup-allowances`** — one-shot provisioning of on-chain statement allowances via Sudo
- **`statement-latency-bench`** — cohort/ring-topology latency benchmark
- **`statement-ops-bench`** — per-node operation benchmark (submit / propagation / subscribe / loop / query) plus account-quota admin (show-quota / set-quota)
- **`statement-dht-bench`** — stepped load on a v2 DHT network with a delivery and placement check

## Building

```bash
cargo build --release
```

## Setup: Statement Allowances

Before running the benchmark, each account needs an on-chain statement allowance. Run this once
(or whenever you change `--num-clients`):

```bash
setup-allowances \
  --rpc-endpoints ws://localhost:9944 \
  --sudo-seed "//Alice" \
  --num-clients 100
```

This submits `Sudo(batch_all(set_storage(...)))` transactions to write allowances for all
deterministic benchmark accounts, then verifies each allowance exists at the finalized block.

### setup-allowances Arguments

| Argument                 | Description                                      | Default   |
| ------------------------ | ------------------------------------------------ | --------- |
| `--rpc-endpoints`        | Comma-separated WebSocket URLs (required)        | -         |
| `--sudo-seed`            | Sudo seed/SURI, e.g. "//Alice" (required)        | -         |
| `--num-clients`          | Number of accounts to provision                  | 100       |
| `--allowance-batch-size` | Accounts per `set_storage` call                  | 100       |
| `--allowance-max-count`  | Max statements allowed per account               | 100000    |
| `--allowance-max-size`   | Max total statement bytes per account            | 1000000   |
| `--max-batch-calls`      | Max calls per `batch_all` transaction            | 100       |

## Running the Benchmark

Basic example:

```bash
statement-latency-bench \
  --rpc-endpoints ws://localhost:9944,ws://localhost:9945 \
  --num-clients 10 \
  --messages-pattern "5:512"
```

Multi-round with custom settings:

```bash
statement-latency-bench \
  --rpc-endpoints ws://node1:9944,ws://node2:9944 \
  --num-clients 100 \
  --num-rounds 10 \
  --interval-ms 5000 \
  --messages-pattern "5:512,1:5120"
```

### statement-latency-bench Arguments

| Argument                | Description                                         | Default |
| ----------------------- | --------------------------------------------------- | ------- |
| `--rpc-endpoints`       | Comma-separated WebSocket URLs (required)           | -       |
| `--num-clients`         | Number of clients to spawn                          | 100     |
| `--messages-pattern`    | Message pattern "count:size" (e.g., "5:512,3:1024") | "5:512" |
| `--num-rounds`          | Number of benchmark rounds                          | 1       |
| `--interval-ms`         | Interval between rounds (ms)                        | 10000   |
| `--receive-timeout-ms`  | Timeout for receiving messages (ms)                 | 5000    |
| `--statement-expiry-ms` | Statement expiry time (ms)                          | 600000  |
| `--skip-sync`           | Skip time synchronization (for local testing)       | false   |

## How It Works

1. Clients are distributed round-robin across RPC endpoints
2. Each client sends statements with unique topics
3. Each client subscribes to statements from the next client in the ring
4. Latency is measured from submission to receipt via subscription

## Output

Results are logged with min/avg/max statistics for:
- Send duration
- Receive duration
- Full latency

Example output:
```
Benchmark Results: send_min=0.045s send_avg=0.123s send_max=0.234s receive_min=2.134s receive_avg=3.456s
receive_max=5.678s latency_min=2.234s latency_avg=3.567s latency_max=5.789s
```

## Per-Node Operation Benchmark (`statement-ops-bench`)

`statement-ops-bench` measures individual statement-store RPC operations on specific nodes.

Each benchmarking subcommand requires a signing key with an on-chain statement allowance;
`query` is read-only and needs none.

### Shared arguments

`submit`, `propagation`, `subscribe`, and `loop` all accept:

| Argument             | Description                                    | Default                             |
| -------------------- | ---------------------------------------------- | ----------------------------------- |
| `--seed`             | SURI/seed phrase used to sign statements       | derived from `//StatementClient//0` |
| `--message-size`     | Statement payload size (bytes)                 | 512                                 |
| `--base-expiry-secs` | Statement expiry offset from "now" (seconds)   | 600                                 |

### `submit` — per-node submit duration

Sequentially submits N statements to each endpoint, with a distinct channel per statement
and a strictly increasing expiry. Reports per-node min/avg/max.

```bash
statement-ops-bench submit \
  --rpc-endpoints ws://node1:9944,ws://node2:9944 \
  --iterations 100 \
  --message-size 512 \
  --seed "your account seed"
```

| Argument            | Description                                                | Default   |
| ------------------- | ---------------------------------------------------------- | --------- |
| `--rpc-endpoints`   | Comma-separated WebSocket URLs (required)                  | -         |
| `--iterations`      | Timing samples per endpoint                                | 1         |
| `--iteration-batch` | Submits issued in parallel per timing sample               | 1         |
| `--topic`           | 32-byte hex topic for every statement                      | derived   |

With `--iteration-batch B`, each timing sample kicks off B submits in parallel on the
same ws connection and records the wall-clock from kick-off to all-completed as one
sample — so a sample measures pipelined throughput rather than a single round-trip.
Total submissions per endpoint is `--iterations × --iteration-batch`. The default of `1`
gives one submit per sample.

```bash
# 20 samples of 50 pipelined submits each = 1000 submissions per endpoint
statement-ops-bench submit \
  --rpc-endpoints ws://node1:9944 \
  --iterations 20 \
  --iteration-batch 50 \
  --seed "your account seed"
```

### `propagation` — submit→subscribe latency for each pair

For every (submit-endpoint, subscribe-endpoint) pair in the Cartesian product, opens
**two separate** ws connections (one per side), submits a statement, and measures the
time until the subscription receives it. Same-node pairs (submit and subscribe on the
same node, on independent connections) are included.

```bash
statement-ops-bench propagation \
  --submit-endpoints ws://node1:9944,ws://node2:9944 \
  --subscribe-endpoints ws://node1:9944,ws://node3:9944 \
  --iterations 10 \
  --message-size 512 \
  --seed "your account seed"
```

| Argument                 | Description                                            | Default |
| ------------------------ | ------------------------------------------------------ | ------- |
| `--submit-endpoints`     | Comma-separated WebSocket URLs to submit on (required) | -       |
| `--subscribe-endpoints`  | Comma-separated WebSocket URLs to read on (required)   | -       |
| `--iterations`           | Iterations per (submit, subscribe) pair                | 1       |
| `--drain-timeout-ms`     | Max wait for the initial subscription dump (ms)        | 2000    |
| `--receive-timeout-ms`   | Max wait for the propagated statement (ms)             | 5000    |
| `--topic`                | 32-byte hex topic for every iteration                  | derived |

With `--topic`, the initial dump may legitimately contain prior matching statements;
those are drained and excluded from the propagation timer.

### `subscribe` — per-node retrieval latency

For each endpoint, ensures a matching seed statement exists and then opens
`--reads-per-node` subscriptions filtered to its topic. Latency is measured from
subscribe-open to receipt of the initial dump containing the seed.

Seed handling:
- **No `--topic`**: the topic is derived per run and is guaranteed unique, so
  the seed is always submitted.
- **With `--topic`**: the seed step is **skipped** (`seed=NotSeeded` in the log);
  the read step then succeeds only if a matching statement is already in the
  store (or arrives live within the drain timeout), and otherwise times out
  cleanly with `first_error="Timed out waiting..."`.

```bash
statement-ops-bench subscribe \
  --rpc-endpoints ws://node1:9944,ws://node2:9944 \
  --reads-per-node 10 \
  --message-size 512 \
  --seed "your account seed"

# Read an existing statement under a known topic without writing a new one
# (no seed is ever submitted when --topic is set; reads time out if nothing
# matches):
statement-ops-bench subscribe \
  --rpc-endpoints ws://node1:9944 \
  --reads-per-node 10 \
  --topic 0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef \
  --seed "your account seed"
```

| Argument             | Description                                              | Default |
| -------------------- | -------------------------------------------------------- | ------- |
| `--rpc-endpoints`    | Comma-separated WebSocket URLs (required)                | -       |
| `--reads-per-node`   | Read operations per endpoint                             | 1       |
| `--settle-ms`        | Wait after seeding before issuing reads (ms)             | 100     |
| `--drain-timeout-ms` | Max wait for the initial subscription dump (ms)          | 2000    |
| `--topic`            | 32-byte hex topic to seed with and filter reads to       | derived |
| `--assert-once`      | Assert exactly-once delivery (requires `--topic`)        | false   |

#### `--assert-once` — check exactly-once delivery

Turns the read into a correctness check: each read drains the initial dump, then watches
one further `--drain-timeout-ms` idle window for a duplicate or a live re-delivery. A read
passes only if it received the statement exactly once, and the process exits non-zero
unless every read on every endpoint passed — so it can gate a CI step or a shell script.

Absent, duplicated, and multiple-distinct-statement reads all fail. Since it needs a known
topic to filter on, `--topic` is required.

```bash
statement-ops-bench subscribe \
  --rpc-endpoints ws://node1:9944,ws://node2:9944 \
  --reads-per-node 5 \
  --topic 0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef \
  --assert-once \
  --seed "your account seed"
```

The summary line spells out the verdict:
```
subscribe endpoint=ws://node1:9944 ok=5 fail=0 min=0.0031s avg=0.0052s max=0.0114s n=5 seed=NotSeeded assert_once=PASS: received the statement exactly once on each of 5 reads
```

### `loop` — periodic execution

Periodically runs `submit`, `propagation`, and `subscribe` across the provided
endpoints (used as both submit and subscribe sides for propagation). Stops when
`--iterations`, `--duration-secs`, or Ctrl-C arrives first.

```bash
statement-ops-bench loop \
  --rpc-endpoints ws://node1:9944,ws://node2:9944 \
  --interval-secs 30 \
  --iterations 10 \
  --submit-iterations 50 \
  --propagation-iterations 5 \
  --reads-per-node 5 \
  --seed "your account seed"
```

| Argument                         | Description                                        | Default   |
| -------------------------------- | -------------------------------------------------- | --------- |
| `--rpc-endpoints`                | Comma-separated WebSocket URLs (required)          | -         |
| `--interval-secs`                | Interval between cycles                            | 30        |
| `--iterations`                   | Maximum number of cycles                           | unbounded |
| `--duration-secs`                | Maximum duration of the loop                       | unbounded |
| `--submit-iterations`            | Per-cycle submit iterations, per endpoint          | 1         |
| `--propagation-iterations`       | Per-cycle propagation iterations, per pair         | 1         |
| `--reads-per-node`               | Per-cycle reads per endpoint                       | 1         |
| `--drain-timeout-ms`             | Drain timeout for the propagation portion (ms)     | 2000      |
| `--receive-timeout-ms`           | Receive timeout for the propagation portion (ms)   | 5000      |
| `--subscribe-drain-timeout-ms`   | Drain timeout for the subscribe portion (ms)       | 2000      |
| `--settle-ms`                    | Settle time before reads in the subscribe portion  | 100       |
| `--new-connection-per-iteration` | Reconnect at the start of every cycle              | true      |

Topics are always derived per cycle; `loop` takes no `--topic`, and its subscribe portion
never runs the `--assert-once` check.

`--new-connection-per-iteration` takes an explicit boolean and defaults to **true**: each
cycle after the first opens a fresh WebSocket connection to every endpoint, which exercises
connection setup and keeps a long run from riding on one aging connection. Pass `false` to
reuse the connections opened at startup:

```bash
statement-ops-bench loop \
  --rpc-endpoints ws://node1:9944 \
  --duration-secs 3600 \
  --new-connection-per-iteration false \
  --seed "your account seed"
```

### `query` — list store contents sorted by expiry

Lists the statements currently held by each node, sorted by the time they will
expire (soonest first). Read-only: nothing is submitted and no seed is needed.

The public statement RPC has no dump/get method, so the command opens a
`statement_subscribeStatement` subscription per endpoint, collects the initial
dump (the replay of everything already in the store that matches the filter)
and unsubscribes at the dump boundary. The result is a point-in-time snapshot.

```bash
# All statements on each node, soonest-to-expire first
statement-ops-bench query \
  --rpc-endpoints ws://node1:9944,ws://node2:9944

# Only statements carrying a known topic
statement-ops-bench query \
  --rpc-endpoints ws://node1:9944 \
  --topic 0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef
```

| Argument             | Description                                       | Default        |
| -------------------- | ------------------------------------------------- | -------------- |
| `--rpc-endpoints`    | Comma-separated WebSocket URLs (required)         | -              |
| `--topic`            | List only statements carrying this 32-byte hex topic | whole store |
| `--drain-timeout-ms` | Max gap between consecutive dump events (ms)      | 15000          |

Example output:
```
query endpoint=ws://node1:9944 filter=any n=2 undecodable=0 (sorted by expiry, soonest first)
  [0] hash=0x90b3... expires_at=1765432100 (expires in 9m32s) seq=3 data_len=512 account=0x1c5e... channel=0x7d01... topics=[0xdead...]
  [1] hash=0x44af... expires_at=1765432700 (expires in 19m32s) seq=0 data_len=512 account=0x1c5e... channel=none topics=[0xbeef...]
```

`--drain-timeout-ms` (default 15000) bounds the gap between consecutive dump
events, not the total dump duration. Dump events carry up to ~4 MiB of
statements each, so the first event of a large dump can take several seconds
to arrive on WAN links; raise the timeout if a busy node still times out.
Per-endpoint failures are logged and skipped; the command exits non-zero only
if every endpoint fails.

### Output format

Per-endpoint and per-pair lines are logged at INFO level. Examples:
```
submit endpoint=ws://A ok=100 fail=0 min=0.0042s avg=0.0061s max=0.0123s n=100
propagation submit_endpoint=ws://A subscribe_endpoint=ws://B ok=10 fail=0 prop_min=0.012s prop_avg=0.034s prop_max=0.087s submit_avg=0.005s n=10
subscribe endpoint=ws://A ok=10 fail=0 min=0.003s avg=0.005s max=0.011s n=10 seed=Submitted
```

## Managing Account Quotas (`admin`)

Each account's statement-store quota is an on-chain **allowance**
(`StatementAllowance { max_count, max_size }`) stored under the unhashed key
`":statement_allowance:" ++ account_id`. An account with **no allowance** (or a
zeroed one) has every statement submission rejected, and any statements it already
has in the store are automatically evicted by the nodes.

The `statement-ops-bench admin` subcommand reads and sets this quota:

- **`show-quota`** — read-only (`state_getStorage`); needs no key.
- **`set-quota`** — writes via a `Sudo(System.set_storage)` extrinsic, so it needs
  the chain's **sudo key**. It waits for finalization and reads the value back to verify.

The account is given as an SS58 address **or** a 32-byte hex id (with or without `0x`).

**`admin set-quota` vs `setup-allowances`** — both write the same
`":statement_allowance:" ++ account_id` storage key via Sudo, and differ only in who they
target. `setup-allowances` provisions the whole cohort of deterministic benchmark accounts
in batches, so it is the one to run before `statement-latency-bench`. `admin set-quota`
targets **one** account named on the command line, which makes it the tool for inspecting
or repairing a single account, for granting an allowance to an account outside the
benchmark cohort, and for the quota-zero eviction procedure below.

### 1. Read an account's quota

```bash
statement-ops-bench admin show-quota \
  --rpc-endpoint ws://localhost:9944 \
  --account 5DA1vuQ442HZQMkpk5idSUiQGrhJ6fkzW1rxETB7QviHvVRi
```

| Argument         | Description                                        | Default |
| ---------------- | -------------------------------------------------- | ------- |
| `--rpc-endpoint` | Single WebSocket URL (required)                    | -       |
| `--account`      | SS58 address or 32-byte hex id (required)          | -       |

Prints one of:
```
account=30494cb9… quota: max_count=100000 max_size=1000000
account=30494cb9… quota: max_count=0 max_size=0 (depleted)
account=30494cb9… has NO quota set
```

### 2. Set an account's quota

```bash
statement-ops-bench admin set-quota \
  --rpc-endpoint ws://localhost:9944 \
  --account 5DA1vuQ442HZQMkpk5idSUiQGrhJ6fkzW1rxETB7QviHvVRi \
  --sudo-seed //Alice \
  --max-count 100000 \
  --max-size 1000000
```

It submits the sudo extrinsic, waits for it to finalize, and re-reads the value;
a successful run prints the new quota.

| Argument         | Description                                        | Default |
| ---------------- | -------------------------------------------------- | ------- |
| `--rpc-endpoint` | Single WebSocket URL (required)                     | -       |
| `--account`      | SS58 address or 32-byte hex id (required)            | -       |
| `--max-count`    | Max statements allowed for the account (required)    | -       |
| `--max-size`     | Max total statement bytes for the account (required) | -       |

**Providing the sudo key** — exactly one source is required:

| Flag | Source |
| ---- | ------ |
| `--sudo-seed <SURI>`      | inline SURI (`//Alice`, a mnemonic, a `0x`-hex seed); also read from `STATEMENT_SUDO_SEED` |
| `--sudo-seed-file <PATH>` | a file holding a SURI, or a substrate node keystore key file |
| `--sudo-json <PATH>`      | a Polkadot-JS encrypted JSON account backup |

For `--sudo-json`, supply the unlock password with `--sudo-password`,
`STATEMENT_SUDO_PASSWORD`, `--sudo-password-file <PATH>`, or
`--sudo-password-interactive` (hidden prompt).

### 3. Clear all stored statements for an account

Nodes automatically evict any statements that exceed an account's quota, so setting the
quota to **0** effectively removes all of that account's statements from every node. The
procedure is to read and record the current quota, set it to 0, wait ~5 minutes for the
statements to be removed from all nodes, then **restore the original quota**.

> ⚠️ **The restore step (4) is mandatory.** While the quota is 0 the account cannot
> submit any statements — every submission is rejected. If you forget to restore it,
> the account is effectively bricked until a non-zero quota is set again. **Record the
> original values in step 1 before changing anything.**

**Step 1 — read and RECORD the current quota** (you need these to restore):
```bash
statement-ops-bench admin show-quota \
  --rpc-endpoint ws://localhost:9944 \
  --account "$ACCOUNT"
# Note the printed max_count and max_size, e.g. 100000 / 1000000.
```

**Step 2 — set the quota to 0** (causes each node to evict the account's statements):
```bash
statement-ops-bench admin set-quota \
  --rpc-endpoint ws://localhost:9944 \
  --account "$ACCOUNT" \
  --sudo-seed //Alice \
  --max-count 0 --max-size 0
```

**Step 3 — wait ~5 minutes** for the statements to be removed from all nodes. Optionally
confirm with `query` that the account no longer appears:
```bash
statement-ops-bench query --rpc-endpoints ws://localhost:9944
```

**Step 4 — restore the original quota (VERY IMPORTANT):**
```bash
statement-ops-bench admin set-quota \
  --rpc-endpoint ws://localhost:9944 \
  --account "$ACCOUNT" \
  --sudo-seed //Alice \
  --max-count 100000 --max-size 1000000   # the values recorded in step 1
```

After step 4, `show-quota` again reports the original `max_count` / `max_size` and
the account can submit statements again.

## DHT Benchmark (`statement-dht-bench`)

Loads a v2 DHT statement network step by step and times how long a statement takes to reach its K
XOR-closest nodes, and checks at the end that every replica still holds it. Nothing expires during
a run, so every node's store grows by its K/N share of the load.

Traffic:

- **Load.** The accounts submit in turn, round-robin over the nodes, each statement on a fresh
  topic and without a channel. The rate follows `--load-steps` and stops after the last step.
- **Probes.** By default five per second from their own accounts, rotating over a fixed pool of 200
  topics, each written through a node that is not a replica of its topic.

Before the load starts, every node subscribes to the pool topics it is a replica of, and the
subscriptions stay open for the whole run. A topic subscription changes the node's affinity filter,
and on every filter change its peers replay their whole stores to it, so the subscriptions open
while the stores are empty. A node restart or a dropped subscription costs that node such a replay,
and the bench's exit costs every node one.

Checks:

- **Delivery.** A probe must reach all K replicas within `--probe-deadline-secs`. A replica that
  was offline at some point since the probe was written is excused, and the probe counts as
  `excused` when only such replicas miss it.
- **Restart.** A node is offline from the moment its connection drops until its subscriptions are
  open again and have replayed its store. The replay must hold every probe that the node had
  stored. A subscription that breaks while the node stays up, because the bench read it too slowly
  or an event did not decode, is no outage: the bench logs the cause and subscribes again. A probe
  that only such a replica did not report in time counts as `unobserved`, from the break until
  the replay of the new subscription ends. It fails nothing, and the closing line of the run gives
  the count.
- **Final.** At the end every node is read through a second subscription to the same topics, which
  leaves its filter unchanged while the first one is open. A probe gone from a replica that had
  stored it is `lost`, and one that a replica never stored although it stayed online from the
  probe's write to its deadline is `undelivered`.
  Both fail the run. A probe that a restarted replica still misses is `catching_up` and fails
  nothing. A probe that a replica stores although its subscription never reported it is
  `unreported`: the subscription of that node went silent, so the delivery violations that name
  the node say nothing about delivery.

Restarting nodes during a run is a supported scenario. The end report says for each restarted node
how long it was away and how long after its return it had the probes that it missed. A probe that
waited for an offline replica and still reached it within the deadline counts as in time with its
full latency, so an outage raises the percentiles of its load step.

The probes measure the best case. A replica subscribed to a topic advertises it, so its peers send
it the probes of that topic even where the DHT routing alone would miss it. The load statements,
which nobody subscribes to, travel by the DHT routing only, and the bench does not check where they
land.

Accounts: load `0..load_accounts`, then the probe accounts. Provision all of them with the same
allowance, above what a node holds per account: the K/N share of an account's load, and all of a
probe account's probes, as an account may keep writing to one probe topic. The bench refuses to
start when the allowance count is too small. It does not know the allowance size, and a size that
is too small shows up as rejected statements.

```bash
setup-allowances \
  --rpc-endpoint ws://node0:9944 \
  --sudo-seed "//Alice" \
  --num-clients 10600 \
  --allowance-max-count 2000 \
  --allowance-max-size 3000000
```

Run, listing every statement node, as probes are checked against the K closest of them:

```bash
statement-dht-bench \
  --rpc-endpoints ws://node0:9944,ws://node1:9944,...,ws://node79:9944 \
  --replication-factor 20 \
  --load-steps 2500:600,5000:600,10000:600,15000:1980,2500:300 \
  --duration-secs 6000
```

These steps write 40.95M statements, ~10.2M per node with K = 20 of 80 nodes. A full store refuses
new statements (`StoreFull`) instead of evicting old ones, and the node defaults stop at 4,194,304
statements and 2 GiB, so run the nodes with room for the busiest one, e.g.
`--statement-store-max-total-statements 16000000 --statement-store-max-total-size 21474836480`.

Every minute the run logs the delivery of the probes that settled in that minute, one line per load
step and one `idle` line for the probes written after the load, then the violation count so far. At
the end it logs the same lines for the whole run, in this shape:

```text
  <step>:<rate>/s: <n> probes, <n> on all replicas in time; all replicas p50 <s> p90 <s> p99 <s> max <s>; first replica p50 <s> p99 <s>
```

A step label names the configured rate. The end report also says what the nodes took in each step,
so read the delivery lines against it:

```text
  <step>:<rate>/s: <n> accepted of <n> planned (<share>%), <rate>/s
```

Metrics on `--metrics-addr` (default `0.0.0.0:9615`):

| Metric | Meaning |
| --- | --- |
| `statement_dht_submit_total{class,result}` | Submissions by class (`load`, `probe`) and node reply: its status, `error` for a JSON-RPC error, `rpc_error` for no reply |
| `statement_dht_load_skipped_total` | Load the bench skipped after falling more than a second behind |
| `statement_dht_checks_total{check,result}` | `delivery` (`ok`, `excused`, `unobserved`, `violation`) per probe; `restart` (`ok`, `violation`) per probe that a returned node had stored; `final` (`ok`, `lost`, `catching_up`, `unreported`) per probe and replica, `undelivered` per probe |
| `statement_dht_resubscriptions_total` | Probe subscriptions opened again after a node dropped them |
| `statement_dht_probe_first_replica_seconds{step}` | Probe submission to its storage on the first replica |
| `statement_dht_probe_all_replicas_seconds{step}` | Probe submission to its storage on all K replicas |

The run refuses to start if two endpoints lead to the same node, if the endpoints do not outnumber
K, or if the metrics server does not start. A delivery violation is logged with the probe hash, its
topic and the nodes involved. The final check logs the lost probes as a count per node and the
undelivered probes as one count, each with one example hash. At the end the run logs every metric
series except the histogram buckets and exits with an error if any check failed, if a node answered
a statement with anything but `new` or `known` (e.g. `rejected` by a full store, or a JSON-RPC
error), if the final check could not read every node, if no probe was checked at all, or if the
nodes accepted no statement of a load step. A submission that gets no reply fails nothing, as a
write to a node that restarts ends this way. An interrupted run still waits one probe deadline and
makes the final check, and it skips only the check of the load steps.
