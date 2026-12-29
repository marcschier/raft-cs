# 🧭 raft-cs

[![CI](https://github.com/marcschier/raft-cs/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/marcschier/raft-cs/actions/workflows/ci.yml) [![NuGet](https://img.shields.io/nuget/v/RaftCs?logo=nuget&label=NuGet)](https://www.nuget.org/packages/RaftCs) [![GitHub Packages](https://img.shields.io/badge/GitHub%20Packages-RaftCs-2088FF?logo=github&logoColor=white)](https://github.com/marcschier/raft-cs/pkgs/nuget/RaftCs)

A pure-managed, **NativeAOT-ready** implementation of the **[Raft consensus algorithm](https://raft.github.io/)** for modern .NET. No native dependency.

`Raft` is a customizable **core consensus module** — modeled on [tikv/raft-rs](https://github.com/tikv/raft-rs) — with **bring-your-own log, state machine, and transport**. The deterministic state machine (`RaftCore`) is wrapped by an asynchronous `RaftNode` that owns timers, transport, and storage, so you get a working replica out of the box and can swap any piece.

## ✨ Why Raft

- **Complete consensus**: leader election with **pre-vote**, log replication and commit, **snapshots** with log compaction, **joint-consensus** membership changes with learners, and **leadership transfer**.
- **Low-latency replication**: **optimistic pipelining**, per-peer **flow control** (message- and byte-windowed), **batched** network sends, and **asynchronous storage writes** that let the leader replicate to followers in parallel with persisting to its own disk.
- **Robust under failure**: optional **check-quorum** step-down when a leader loses contact with a majority, an **uncommitted-log byte cap** that protects against unbounded log growth when quorum is lost, and internal **proposal forwarding** from followers to the leader.
- **Observable**: push streams for **leadership/role changes** and **committed membership** (plus poll properties), so applications react to elections and reconcile configuration against committed state without polling.
- **Replaceable everything**: the `IRaftStorage` and `IRaftTransport` abstractions ship with an in-memory + file (WAL) store and an in-memory + NanoMsg (NNG/nanomsg) transport.
- **Fast**: `readonly struct`/`readonly ref struct` building blocks, `Span<byte>`/`BinaryPrimitives`/`stackalloc` codecs, `ArrayPool` framing, an `Inflights` ring buffer, and no LINQ on hot paths.
- **NativeAOT & trimming clean** on .NET 8/9/10 — the library is annotated `IsAotCompatible`, and the test suite itself runs as a NativeAOT binary.
- **Broad reach**: targets `netstandard2.0`, `netstandard2.1`, `net8.0`, `net9.0`, `net10.0`, and `net11.0` (polyfilled on older runtimes).
- **Verified against raft-rs**: a behavioral-parity harness drives both implementations through identical scenarios and compares the committed logs.

## 📦 Install

```shell
dotnet add package RaftCs
```

Replaceable transport and storage ship as separate opt-in packages:

```shell
dotnet add package RaftCs.Transport            # IRaftTransport + in-memory transport
dotnet add package RaftCs.Transport.NanoMsg    # NNG/nanomsg (BUS) transport
dotnet add package RaftCs.Storage.File         # crash-safe file (WAL) IRaftStorage
```

All packages are **strong-named** — every assembly is signed with one shared key, public-key token `dfdc46ace5e226f1` — so they can be referenced from strong-named (signed) assemblies. Strong naming here is an identity mechanism only, not a security guarantee.

## 🚀 Quick start

```csharp
using Raft;
using Raft.Configuration;
using Raft.Storage;
using Raft.Transport;

ulong[] cluster = { 1, 2, 3 };
await using var network = new InMemoryNetwork();

var node = new RaftNode(
    new RaftConfig { Id = 1, ElectionTick = 10, HeartbeatTick = 1, PreVote = true },
    new MemoryStorage(new ConfState(cluster)),
    network.CreateNode(1));

await node.StartAsync();
await node.ProposeAsync(System.Text.Encoding.UTF8.GetBytes("set x = 1"));

await foreach (var command in node.Committed.ReadAllAsync())
{
    Console.WriteLine(System.Text.Encoding.UTF8.GetString(command.Span));
}
```

See [`samples/Raft.Samples`](samples/Raft.Samples) for a runnable three-node demo.

## 🛠️ Build & test

Use the .NET 11 SDK to build and install the .NET 8, 9, 10, and 11 runtimes to run every test target.

```shell
dotnet build Raft.slnx -c Release
dotnet test --solution Raft.slnx -c Release
```

## 📚 Documentation

- [Getting started](docs/getting-started.md)
- [Adoption guide](docs/adoption.md) — state machine, bootstrapping, snapshots & compaction, transports, operations
- [Architecture](docs/architecture.md)
- [Wire format](docs/wire-format.md)
- [API reference](docs/api.md)

## Release 1.1.6

Updates .NET 10 servicing dependencies, refreshes the test framework and polyfills, updates the
NanoMsg transport dependency to NanoMsgSharp 1.1.5, and refreshes the Rust interop dependencies.

## Release 1.1.5

Updates the .NET 10 SDK and servicing dependencies, refreshes TUnit, and updates the NanoMsg transport dependency to NanoMsgSharp 1.1.4.

## Release 1.1.4

Adds `CommittedItems` with each command's log index and term, application snapshot creation,
snapshot delivery to lagging followers, and snapshot restoration before replay on restart.
File storage compaction now bounds disk use when the file's access rules can be preserved,
while retaining snapshot generation, membership, and hard state. Recovery validates damaged
snapshots and incomplete log writes, and stopped nodes fail pending snapshot requests.
Existing payload-only consumers can continue using `Committed`.

Stores written with the new membership and compaction formats require a compatible reader;
see the [upgrade and rollback guidance](docs/architecture.md#raftlog-and-storage).
Releases publish all four packages to GitHub Packages only after every CI gate passes,
then promote those same packages to nuget.org.

## 🧪 Samples & Interop

- [In-memory cluster](samples/Raft.Samples) — three nodes elect a leader and replicate commands over the in-memory transport; runs anywhere.
- [raft-rs behavioral parity](interop/README.md) — a Rust harness wrapping tikv/raft-rs produces golden traces that the .NET implementation must reproduce.

## 📄 License

[MIT](./LICENSE)
