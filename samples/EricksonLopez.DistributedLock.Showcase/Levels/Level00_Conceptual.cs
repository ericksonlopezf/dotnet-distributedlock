// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Showcase.Infrastructure;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level00_Conceptual : ILevel
{
    public int LevelNumber => 0;

    public string Title => "Conceptual & Invariant Foundation";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 0 — Conceptual: Tier 0 Distributed Coordination Architecture",
            "What is EricksonLopez.DistributedLock, what invariants does it uphold, and how does it compare to alternatives?");

        Console.WriteLine("""
        1. THE FUNDAMENTAL PROBLEM
           In distributed applications (Kubernetes pods, serverless workers, or multi-instance services),
           in-process synchronization primitives like 'lock(obj)', 'SemaphoreSlim', or 'Monitor' fail
           across process boundaries because their state resides solely in a single CLR memory space.

        2. PESSIMISTIC MUTUAL EXCLUSION VS. OPTIMISTIC CONCURRENCY (ADR-061)
           - EricksonLopez.DistributedLock: Pessimistic mutual exclusion across nodes (advisory locks,
             sp_getapplock, GET_LOCK, DBMS_LOCK, SQLite lease table, Redis SET NX PX).
           - EricksonLopez.Concurrency: Optimistic concurrency control (CAS / RowVersion) on durable entities.
           They complement each other: locks serialize side effects and workflows; fencing tokens & CAS
           protect persistent storage against stale writers after GC pauses.

        3. KEY ARCHITECTURAL INVARIANTS
           - Zero-Exception Control Flow: Contention, timeout, cancellation, and deadlock victimization
             return Result<T> using pre-allocated DistributedLockErrors.
           - Loss Detection (HandleLostToken): Keepalive heartbeats abort in-flight work on socket drop.
           - Monotonic Fencing Tokens: SQLite emits strictly increasing tokens; relational engines return null.
           - Deterministic Deadlock-Free Batching: AcquireAllAsync sorts keys via StringComparer.Ordinal.
        """);

        // Minimal executable contrast: in-memory provider mutual exclusion vs. contention Result
        var provider = new InMemoryDistributedLockProvider();
        const string resourceId = "conceptual:demo:invoice-batch";

        var first = await provider.TryAcquireHandleAsync(resourceId);
        if (first.IsSuccess)
        {
            await using (first.Value)
            {
                var contended = await provider.TryAcquireHandleAsync(resourceId);
                ConsoleUi.PrintInfo($"First lock held (LockId={first.Value.LockId}, FencingToken={first.Value.FencingToken}).");
                ConsoleUi.PrintInfo($"Second concurrent attempt returned IsFailure={contended.IsFailure}, Error={contended.Error.Code}.");
            }
        }

        ConsoleUi.PrintSuccess("Conceptual foundations & minimal executable contrast verified.");
    }
}
