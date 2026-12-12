# What blockchain nodes and validators actually run

Research notes behind `src/chain.rs`. The purpose is narrow: before claiming
FurlDB can serve validator analytics, establish what a validator node is
**already** running, so we know what we can read and what we would be adding.

Sources are primary where possible (client documentation, `doc/files.md`,
project wikis). Where a claim is from secondary material it is marked.

---

## 1. The table

| Network | Client | State database | Bulk data | Notes |
|---|---|---|---|---|
| Bitcoin | Bitcoin Core | **LevelDB** (`chainstate/`, `blocks/index/`) | `blkNNNNN.dat` / `revNNNNN.dat`, 128 MiB each | Wallets are **SQLite**; BDB is legacy |
| Ethereum (execution) | Geth | **PebbleDB** (default since the Pebble migration; LevelDB via `--db.engine`) | freezer / ancients flat files | `chaindata/`, `nodes/` |
| Ethereum (execution) | Erigon | **MDBX** | flat files | Memory-mapped B+tree |
| Ethereum (execution) | Reth | **MDBX** | static files | |
| Ethereum (consensus) | Prysm | **bbolt** (BoltDB) | — | |
| Ethereum (consensus) | Teku | **RocksDB** | — | |
| Solana | Agave / Jito | **RocksDB** (`BlockStore`, `AccountsDB`) | ledger flat files; **Bigtable** for long-term history | RPC nodes prune to ~2 epochs by default |
| Cosmos Hub | CometBFT + Cosmos SDK | **LevelDB or RocksDB** (KV store) + **IAVL** for app state | — | Consensus engine and app are separate stores |
| Polkadot | Substrate | **RocksDB** (default); ParityDB optional | — | |
| TRON | java-tron | **LevelDB** | — | |
| Avalanche | AvalancheGo | **LevelDB** (geth-derived KV layer) | — | |
| Base / Arbitrum | OP-stack / Nitro | **PebbleDB** (geth-derived) | — | |

### 1.1 Verification notes

**Bitcoin Core** — from `doc/files.md` in the Bitcoin Core repository, which
tabulates the data directory: `blocks/index/` and `chainstate/` are "LevelDB
database"; `blkNNNNN.dat` holds "Actual Bitcoin blocks (dumped in network
format, 128 MiB per file)"; wallets are SQLite databases, with Berkeley DB
retained only for legacy wallet formats. This is the most precisely documented
of the set and should be treated as authoritative.

**Geth** — `chaindata` and `nodes` are served by a key-value engine selected
with `--db.engine`, offering `leveldb` and `pebbledb`, with Pebble now the
default. The freezer (ancients) holds older chain segments in flat files.
Secondary sources describe this consistently; the flag name is the checkable
fact.

**Erigon and Reth** — both use MDBX, a memory-mapped B+tree, rather than an LSM
tree. One secondary source claims roughly 30% improvement over RocksDB/LevelDB
for the Erigon workload; treat that number as unverified.

**Solana** — `BlockStore` and `AccountsDB` are RocksDB. Long-term history is
delegated to Google Bigtable, because a default RPC node with
`--limit-ledger-size` retains only about two epochs. The `solana-bigtable`
project states this explicitly.

**CometBFT / Cosmos** — the consensus engine writes to a KV store (LevelDB by
default in goleveldb-based builds, RocksDB in others), while application state
lives in an IAVL tree layered on top. Two stores, two consistency domains.

**Substrate / Polkadot** — RocksDB is the default backend; ParityDB is an
alternative optimised for different trade-offs.

**Avalanche, Base, Arbitrum** — all descend from go-ethereum's storage layer
and inherit its KV choice.

**Consensus clients (Prysm, Teku)** — reported in project documentation; less
uniformly documented than the execution clients, and the specific engine
matters less here because consensus-client databases are not where validator
duty history lives.

---

## 2. What the table implies

### 2.1 Every one of them is a key-value store or a flat file

Not one production node uses a columnar engine for state. They use LSM trees
(LevelDB, RocksDB, Pebble), B+trees (MDBX, bbolt), or raw files. That is the
correct choice for their workload — point reads and writes of state roots,
accounts, and block bodies, at high write rates.

It is the wrong choice for "rank 50,000 validators by missed duties over the
last 30 epochs", which is a scan and an aggregation. This is precisely the gap
FurlDB exists to fill, and the table is the evidence that the gap is real rather
than assumed.

### 2.2 The dominant engine family is write-optimised

LevelDB, RocksDB and Pebble are all LSM trees. Their design point is sequential
writes and fast point reads, at the cost of read amplification: a point read may
consult several levels, and a range scan merges across sorted runs. Analytics
over such a store either pays that amplification or maintains a separate
projection.

MDBX is the exception — a memory-mapped B+tree with better read behaviour and
much lower write amplification than an LSM for update-heavy state. Erigon and
Reth chose it for exactly that reason.

### 2.3 Attach read-only; never replace

A validator's state database is not a candidate for replacement. It is written
by the client, in the client's format, with the client's consistency rules.
FurlDB's correct posture is:

1. Read the node's data read-only, or receive telemetry over an API.
2. Build columnar projections and maintained aggregates.
3. Never write to the node's database.
4. Never become a second source of truth about consensus.

This mirrors the rule already enforced for FurlPay's payment ledger: SQLite
remains authoritative; FurlDB is a read path.

### 2.4 Two stores per chain, not one

Cosmos has a consensus store and an application store. Ethereum has an
execution store and a consensus store, in different clients with different
engines. Solana has a local RocksDB and a remote Bigtable.

Any validator analytics design that assumes one database per chain will be
wrong on the second chain it touches. Hence `Chain::native_db()` returns one
engine for the *state* database and the research above records the rest.

---

## 3. Consequences encoded in `src/chain.rs`

| Finding | Encoding |
|---|---|
| Bitcoin has no PoS validators | `Chain::has_pos_validators()` returns `false`; `duty_kinds()` has no voting duties |
| Chains disagree on duty names | `DutyKind` is a shared vocabulary, but `duty_kinds()` restricts it per chain |
| Engines differ per chain | `NativeDb` enum, reported by `furldb chains` |
| Duty frequency differs by orders of magnitude | `nominal_slots_per_day()` — 144 (Bitcoin) to 432,000 (Solana) |

The last one matters more than it looks. A missed-duty threshold that is
sensible for Ethereum (7,200 slots/day) is meaningless for Solana (432,000
slots/day). Alerting rules must be expressed as a rate, not a count, and the
rate's denominator must come from the chain.

---

## 4. What this research does not cover

- **Consensus-client internal schemas.** We know Prysm uses bbolt and Teku
  RocksDB; we have not read their table layouts.
- **Pruning and archival modes.** Geth's `--syncmode` and Solana's
  `--limit-ledger-size` change what history exists at all. An analytics layer
  must detect the mode rather than assume archival depth.
- **Reorg depths per chain.** `CanonicalChain` takes
  `confirmations_required` from the caller rather than hard-coding a value,
  because the right number is chain- and risk-dependent. We have not measured
  observed reorg depths per chain here.
- **Bigtable and remote-history paths.** Solana's long-term history is not on
  the validator at all; reading it is a different integration.
- **Performance of reading each engine.** Not benchmarked. Claiming FurlDB can
  scan RocksDB faster than RocksDB's own iterators would require measurement
  we have not done.
