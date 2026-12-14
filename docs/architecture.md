# Cirrus architecture

Diagrams for docs/design.md (which explains why each protocol is safe). GitHub renders the Mermaid blocks.

## Processes and the bucket

```mermaid
flowchart LR
    subgraph clients[Clients]
        C1[put / delete / get / scan]
    end

    subgraph writer["cirrus-writer (one active)"]
        MT[active memtable<br/>+ frozen memtables]
        GC1[group commit<br/>every 100 ms or 4 MiB]
        FL[memtable flush<br/>at 64 MiB]
        BC1[block cache<br/>memory → NVMe]
    end

    subgraph compactor["cirrus-compactor (one active, --gc)"]
        CP[size-tiered compaction]
        GCR[GC: store-clock probe,<br/>fencing commit, deletes]
    end

    subgraph replicas["cirrus-reader (any number)"]
        R1[poll manifest<br/>every 1 s]
        BC2[block cache<br/>memory → NVMe]
    end

    subgraph bucket["Object store bucket: the only durable state"]
        WAL["wal/{id}.wal<br/>create-only, sequential ids<br/>(fence = empty object)"]
        SST["sst/{id}.sst<br/>immutable"]
        MAN["manifest/{version}.pb<br/>create-only CAS"]
        PROBE["gc/clock-probe"]
    end

    C1 --> MT
    MT --> GC1 -->|"PUT If-None-Match: *"| WAL
    MT --> FL -->|PUT| SST
    FL -->|CAS v+1| MAN
    BC1 -->|ranged GET| SST

    CP -->|GET inputs, PUT outputs| SST
    CP -->|CAS v+1| MAN
    GCR -->|PUT + HEAD| PROBE
    GCR -->|DELETE garbage| SST
    GCR -->|DELETE replayed| WAL
    GCR -->|DELETE old, ascending| MAN

    R1 -->|LIST + GET newest| MAN
    BC2 -->|ranged GET| SST
```

## Write path and recovery

```mermaid
sequenceDiagram
    participant C as client
    participant W as writer
    participant S as object store
    C->>W: put(k, v)
    W->>W: append to WAL batch + memtable (one lock, seq n)
    Note over W: invisible to reads until durable (B-14)
    W->>S: PUT wal/{id} If-None-Match: *
    alt created
        S-->>W: 200
        W-->>C: Ok (acknowledged)
    else id taken by a newer writer
        S-->>W: 412
        W-->>C: Err(Fenced), and the writer stops for good
    else response lost
        S--xW: timeout
        W->>S: retry: 412 → read back and compare the write token
    end

    Note over W,S: memtable full
    W->>S: PUT sst/{id}
    W->>S: PUT manifest/{v+1} If-None-Match: * (L0 += sst, replay_after_wal_id)
    W->>S: HEAD manifest/{v} (B-13: not a revival)

    Note over W,S: a new writer opens
    W->>S: CAS manifest: writer_epoch + 1
    W->>S: LIST wal/, PUT fence at max(listed, replay_after) + 1
    W->>S: re-read manifest: still the newest epoch? (B-15)
    W->>S: GET wal objects in (replay_after, fence) → memtable
```

## The simulator

```mermaid
flowchart TB
    SEED[seed] --> CFG[swarm config:<br/>fault types and rates]
    SEED --> WL[workload: client ops,<br/>crashes, takeovers, clock jumps]
    SEED --> EX[executor: one thread,<br/>virtual time, seeded task order]
    CFG --> NET[NetStore: latency, delay rules,<br/>observer hooks]
    NET --> SIM[SimObjectStore<br/>503 / 409 / ambiguous; store clock]
    EX --> P1[writer + zombies]
    EX --> P2[compactor + GC]
    EX --> P3[replicas over SimDisk]
    EX --> P4[clients]
    P1 & P2 & P3 --> NET
    P4 --> P1 & P3
    NET --> CHK[checkers: fencing, GC-at-delete,<br/>structure, revival]
    P4 --> MODEL[register model<br/>with maybe-writes]
    MODEL --> CHK
    CHK --> OUT[pass, or: seed + config +<br/>trace tail + shrunk workload]
```
