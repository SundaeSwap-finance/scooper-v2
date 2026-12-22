# Scooper operator guide

This guide takes a new operator from nothing to a scooper that fills orders
on SundaeSwap v4 mainnet. It also covers upgrades and recovery.

A scooper is a program that builds the transactions ("scoops") that execute
user orders against pools. Only keys on the protocol's authorized scooper
list can scoop.

## What you need

- A Linux x86_64 host.
- A synced `cardano-node` on the same host. The scooper uses its N2N port to
  follow the chain and its socket to submit and to read the mempool. An
  Amaru node works too, see [Run with an Amaru node](#run-with-an-amaru-node).
- The `scooper-v2` binary of the current release, from the
  [releases page](https://github.com/SundaeSwap-finance/scooper-v2/releases),
  or the Docker image (see [Docker](#docker)).
- About 70 ADA for the scooper wallet.

You do not need Blockfrost, Kupo or any other indexer.

## Get started

### 1. Make the signing key

Make the key on the scooper host and keep it there.

```sh
umask 077; mkdir -p keys
openssl genpkey -algorithm ed25519 -out keys/scooper.pem
openssl pkey -in keys/scooper.pem -outform DER | tail -c 32 | xxd -p -c 64 > keys/scooper.skey.hex
openssl pkey -in keys/scooper.pem -pubout -outform DER | tail -c 32 | xxd -p -c 64 > keys/scooper.vkey.hex
python3 -c 'import hashlib; print(hashlib.blake2b(bytes.fromhex(open("keys/scooper.vkey.hex").read().strip()), digest_size=28).hexdigest())'
```

The last line prints your scooper key hash.

### 2. Get the key authorized

Send the key hash to SundaeSwap. The secret key never leaves the host.
SundaeSwap adds the hash to the authorized scooper list on chain. Until then
your scooper follows the chain but its scoops are not valid.

### 3. Write the config

Copy [`config/mainnet-v4.json`](../config/mainnet-v4.json) to the host and
change these values. Leave every other value as it is.

| Key | Set it to |
| --- | --- |
| `protocol.v4.execution.scooper-secret-key-file` | the path of `keys/scooper.skey.hex` |
| `protocol.v4.mempool.socket-path` | the socket of your node |
| `acropolis.module.peer-network-interface.node-addresses` | the N2N `host:port` of your node |
| `acropolis.module.genesis-bootstrapper.byron-genesis-file` and `shelley-genesis-file` | the genesis files of your node |
| `protocol.v4.execution.submit-url` | a fallback that is used only if the socket submit fails. Leave the placeholder if you have no Blockfrost project. |

The user that runs the scooper must be able to connect to the node socket.
Run the node as the same user, or open the permissions of the socket.

The database is the file named by `persistence.sqlite.filename`, relative to
the working directory.

### 4. Start it

```sh
./scooper-v2 --config config.json
```

For a service, use the unit in
[`deploy/scooper-v2.service`](../deploy/scooper-v2.service). Change the user
and the three paths in it to yours.

On an empty database the scooper replays the chain from
`protocol.v4.starting-point`, the block before the v4 protocol started. From
the replay it learns the pools, the orders, the module configs, the reference
scripts, the settings and its own wallet. The replay time grows with the age
of the protocol. On preview, a replay of 7.0 million slots took 67 minutes on
2026-11-27.

### 5. Fund the wallet

The wallet is the enterprise address of your key. Build it with
`cardano-cli address build --payment-verification-key-file <vkey envelope> --mainnet`,
or ask SundaeSwap for it with your key hash.

Send it **at least three UTxOs of 20 ADA or more**. A scoop spends one wallet
UTxO for the fee and holds a second one as collateral. With one UTxO, the
next scoop waits until the first one is on chain.

Fund the wallet **after** the scooper has started its sync. The scooper
learns its UTxOs from the chain as it follows it.

### 6. Check that it works

The scooper serves its status on `server.address`, `127.0.0.1:9999` by
default.

| Check | Healthy |
| --- | --- |
| `curl -s 127.0.0.1:9999/health` | answers |
| `curl -s 127.0.0.1:9999/status` | under `v4`, `sync_pct` is 100 and `tip_slot` follows `network_tip_slot` |
| `http://127.0.0.1:9999/dashboard` | pools and pending orders are listed |
| `curl -s 127.0.0.1:9999/metrics \| grep scooper_orders_scooped_total` | goes up after your key is authorized and orders arrive |

The status surface has no authentication, and `/pause` stops scooping. Keep
`server.address` on loopback or on a private network. Never put it on a
public interface.

For alerts and a dashboard, see [`deploy/README.md`](../deploy/README.md).

## Run with an Amaru node

[Amaru](https://github.com/pragma-org/amaru) has no node socket. The scooper
then reads the mempool over N2N, and submits to the HTTP submit API of Amaru.
Everything else in this guide is the same.

In N2N a node offers its mempool to the peers it connects to. So Amaru
connects to the scooper, and the scooper listens for it. The scooper still
connects to Amaru to follow the chain, as it does with a `cardano-node`.

Start Amaru with the submit API on and the scooper as a peer:

```sh
amaru node run --network mainnet \
  --submit-api-listen-on 127.0.0.1:8090 \
  --peer 127.0.0.1:3010
```

If you already pass `--peer`, repeat it. Then set these keys. All of them
except `node-addresses` are in [`config/amaru.json`](../config/amaru.json),
which you can pass as a second config file:

```sh
./scooper-v2 --config config.json --config amaru.json
```

| Key | Set it to | Environment variable |
| --- | --- | --- |
| `protocol.v4.mempool.n2n.listen` | the address and port the scooper listens on for Amaru, the one in `--peer` | `SCOOPER_V2_PROTOCOL__V4__MEMPOOL__N2N__LISTEN` |
| `protocol.v4.mempool.n2n.node` | the IP address or host name of Amaru | `SCOOPER_V2_PROTOCOL__V4__MEMPOOL__N2N__NODE` |
| `protocol.v4.execution.submit-url` | `http://<amaru>/api/submit/tx`, on the port of `--submit-api-listen-on` | `SCOOPER_V2_PROTOCOL__V4__EXECUTION__SUBMIT-URL` |
| `acropolis.module.peer-network-interface.node-addresses` | the N2N `host:port` of Amaru (`--peers-listen-on`, port 3001 by default) | none, it is a list |

A shell cannot `export` a variable with a `-` in its name. Use `env`, Docker
or systemd to set `SUBMIT-URL`, or set the key in the config file.

`network-magic` and `execute` mean the same as with a socket. When `n2n` is
set, `socket-path` is ignored and you do not have to remove it.

Three rules:

- **The three addresses must be the same node.** A scoop can spend the output
  of a transaction that is still in the mempool. Only the node that has that
  transaction accepts the scoop. For the same reason the scooper does not
  start if `submit-url` is not an `/api/submit/tx` endpoint.
- **Only `node` can connect.** The scooper trusts the transactions it gets
  on this port, and it closes connections from other addresses. If Amaru
  reaches the scooper through NAT or a load balancer, the scooper sees the
  address of that device. Open the port to Amaru only.
- **Do the first sync from a node that has the history.** The replay starts at
  `starting-point`, and an Amaru node that was bootstrapped from a snapshot has
  no blocks from before the snapshot. The scooper does not report this: it
  continues from the tip and says it is synced, with 0 pools. Set
  `node-addresses` to a `cardano-node` for the first sync. When it is done,
  stop the scooper, set `node-addresses` to Amaru, and start it again. The
  same applies when you delete the database, or bootstrap Amaru again while
  the scooper is stopped.

To check it, look for `mempool monitor connected to node` in the log.
`scooper_mempool_monitor_connected` is 1, and
`scooper_mempool_last_snapshot_unix` moves with every block.

With a `cardano-node`, keep `socket-path`. It gives the exact content of the
mempool. Over N2N a node only says what enters its mempool, so the scooper
works out from the blocks what left it.

## Upgrade to a new release

1. Read the release notes. They say if the config changes.
2. Stop the scooper.
3. Replace the binary.
4. If the notes name config changes, make them (see the next section).
5. Start the scooper and repeat the checks of step 6 above.

A release with no config change keeps its database.

## When the protocol adds a module

SundaeSwap can add a pool type or a new build of a module without a change
to the pool or order scripts. A pool names its modules by script hash. The
scooper looks each hash up in `protocol.v4.execution.module-scripts`. It does
not scoop a pool that names a hash that is not in that map, and it logs:

```
pool's enabled actions reference unknown module hash(es); the pool is not scooped
```

Your other pools are not affected. To scoop the new pools:

1. Take the new `module-scripts` entries from the announcement, or from
   `config/mainnet-v4.json` of the release that follows it.
2. Put them in your config. An entry is one `{ "hash", "ref-utxo" }` object,
   or a list of them when more than one build of a module is live:
   ```json
   "fee-split": [
     { "hash": "<the build your config has now>", "ref-utxo": "<...>" },
     { "hash": "<the new build>", "ref-utxo": "<...>" }
   ]
   ```
   Keep the old entry. Pools that were created with it still name it.
3. Stop the scooper, delete the database file, and start it. The scooper
   records a reference script when the replay passes its publication, so a
   new entry needs a new replay.

### Release 0.8.0: concentrated liquidity

Release 0.8.0 can scoop concentrated-liquidity pools. SundaeSwap published
the two scripts on mainnet on 2026-11-27. Change `module-scripts` in your
config in two places:

1. Add the concentrated-liquidity entry:
   ```json
   "banded-concentrated-liquidity": {
     "hash": "5c1ec4813a3d5575d521d03682a36b43b8122a4a99c4f2cdcd742194",
     "ref-utxo": "461468832c5ae18b43d70d630c3d6413e2d8b67000e49f05bd77abfea791af96#0"
   }
   ```
2. Make `fee-split` a list. Keep the entry you have and add the second one:
   ```json
   "fee-split": [
     {
       "hash": "1351c687e6359b0030086fc7ddd6cd389f55f97faba3f531c5535688",
       "ref-utxo": "a13a049fe23608b553eaeb61ff85f808315d94e3ff637920e11d86ec6a2dc824#0"
     },
     {
       "hash": "877b40ceda282cf35794c7fb1af72d00280719f8b39515c7c9b1564e",
       "ref-utxo": "ad70bd0e56c43e7174256f6669d314fb2e411fef9afa57e7a4897304f8299790#0"
     }
   ]
   ```

Then stop the scooper, delete the database file and start it, as in the
steps above. [`config/mainnet-v4.json`](../config/mainnet-v4.json) of this
release has both changes.

The existing constant-sum and stableswap pools keep the first `fee-split`
entry. Concentrated-liquidity pools name the second one.

If you install 0.8.0 and do not change the config, it scoops the pools it
scooped before, and it does not scoop concentrated-liquidity pools.

`concentrated-liquidity` is accepted as a name for the
`banded-concentrated-liquidity` role.

## Recover a scooper

If the state of a scooper is wrong, rebuild it from the chain:

1. Stop the scooper.
2. Move the database file away.
3. Start the scooper. It replays from `starting-point`.

Do not add a `protocol.bootstrap` block to make this faster unless you know
the source can list UTxOs by payment credential. The replay is slower and
complete. See [First sync](../README.md#first-sync) in the README.

## What log lines mean

| Log line | Meaning | What to do |
| --- | --- | --- |
| `pool's enabled actions reference unknown module hash(es)` | The pool names a module that your config does not list. | Add the module entry. See above. |
| `pool's scoop action is disabled` | The security council disabled the pool. | Nothing. The scooper scoops it again when it is enabled. |
| `try_add failed error=...` | One order cannot fill now, for the reason given: a price limit, an empty pool, a budget that is too small. | Nothing. The order waits or its owner cancels it. |
| `no orders could be added to batch` | No pending order can fill now. | Nothing. |
| `temporarily quarantining order: fails eval in isolation (suspected scooper bug)` | The scooper built a scoop that the scripts reject. | Report it to SundaeSwap with the order id. Other orders are not affected. |
| `permanently quarantining order` | The order can never be scooped as it was made. | Nothing. Its owner must cancel it. |
| `refused an N2N connection that is not from the configured node` | Something other than `mempool.n2n.node` connected to the mempool port. | If the address is your Amaru node, set `node` to it. If not, close the port to it. |

## Docker

Images are at `ghcr.io/sundaeswap-finance/scooper-v2`, tagged with the
version. Mount your config at `/app/config.json` and a writable volume at
`/app/data`, and point the database into that volume. The node socket and
the key file must be reachable in the container at the paths the config
names.

With an [Amaru node](#run-with-an-amaru-node) there is no socket to mount.
Set `mempool.n2n.listen` to `0.0.0.0:3010` and put both containers on one
Docker network. Then `mempool.n2n.node` can be the name of the Amaru
container, and the port does not have to be published.

In a container, set `server.address` to `0.0.0.0:9999`, and publish the port
on the loopback address of the host only, as below.

```sh
docker run --rm \
  -p 127.0.0.1:9999:9999 \
  -v "$PWD/config.json:/app/config.json:ro" \
  -v scooper-data:/app/data \
  -e SCOOPER_V2_PERSISTENCE__SQLITE__FILENAME=/app/data/scooper-v2-mainnet.db \
  ghcr.io/sundaeswap-finance/scooper-v2:<version>
```

## More

The [README](../README.md) is the reference for the settings this guide does
not need: pool allowlists, the pool blacklist, rate guards, the public
observer instance, and the v3 protocol.
