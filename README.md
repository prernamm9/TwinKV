# TwinKV

A small replicated key-value store in Java 21. Two processes run on localhost. The primary accepts writes, and a read-only replica can fall behind, restart and catch up from its own journal.

**Can two clients both claim the last seat?** Try the same conditional PUT from 40 clients. The [integration test](test.py) checks that exactly one receives HTTP 200, the other 39 receive 412, and the stored value identifies the winner.

## Run it

Use JDK 21 and two terminals in the same directory. No build tool or third-party dependencies are required.

```sh
# Terminal 1
javac TwinKV.java
java TwinKV 8080 primary.log
```

```sh
# Terminal 2
java TwinKV 8081 replica.log 8080
```

From another terminal, start with fresh journals and try two claims.

```sh
curl -i -X PUT -H 'If-None-Match: *' --data 'Ada' http://127.0.0.1:8080/kv/seat
curl -i -X PUT -H 'If-None-Match: *' --data 'Lin' http://127.0.0.1:8080/kv/seat
curl -i http://127.0.0.1:8081/kv/seat
```

The replica returns **Ada** once it has caught up. Stop the replica, send a regular PUT without the conditional header, then restart it with the same command. Compare `GET /revision` on both ports to watch them converge.

## What happens on a write

```mermaid
sequenceDiagram
    participant C as Client
    participant P as Primary
    participant J as Primary journal
    participant R as Replica
    C->>P: PUT /kv/seat
    P->>P: Check condition under lock
    P->>J: Append record and force to disk
    P->>P: Update in-memory index
    P-->>C: 200 and revision
    R->>P: GET /changes/0
    P-->>R: Up to 32 records
    R->>R: Validate, persist and apply in order
```

The [journal](TwinKV.java) serializes the existence check, disk write and index update under one lock. This makes the race easy to reason about. A slow disk also delays reads, so the design favours simplicity over throughput.

| Request | Behaviour |
| --- | --- |
| PUT /kv/{key} | Create or replace up to 65,536 bytes. Returns the new revision. |
| PUT with If-None-Match: * | Claim an unused key. An existing key returns 412 without advancing the revision. |
| GET /kv/{key} | Return bytes with X-Revision, or 404 if absent. |
| GET /revision | Return the last locally applied revision, starting at zero. |
| GET /changes/{cursor} | Return records after the cursor, or 409 if it is ahead. |

Keys accept 1–64 ASCII letters, digits, underscores or hyphens. Each journal line contains the revision, key, Base64 value and CRC32 checksum. On startup, the node discards an unterminated tail and rejects a corrupt complete record.

## Failure tests

Compile first, then run `python3 test.py` with Python 3.10 or later. Tests launch real JVMs on temporary ports with isolated journals.

| Scenario | Assertion |
| --- | --- |
| 40 competing claims | One winner and a single revision |
| Replica offline for 70 writes | Read-only enforcement and identical journals after catch-up |
| Primary unavailable | Replica still serves the previous value and later sees the update |
| Interrupted append | Last complete value survives restart |
| Corrupt complete record | Startup fails |
| Boundary values | Empty and 64 KiB values round-trip, oversized writes fail |

## Limits

This is a local learning project. Replication is asynchronous, so a successful write can still be missing from the replica. Read from the primary for immediate consistency. There is no leader election or automatic failover. Always pair a replica with the same primary history because revision numbers alone cannot detect divergent histories.

The journal grows indefinitely and is replayed into memory. Each process listens only on loopback and has no authentication. Use disposable demo data.
