// Copyright © Erickson Lopez. MIT License.
using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Showcase.Infrastructure;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level07_HandleLostToken : ILevel
{
    public int LevelNumber => 7;

    public string Title => "HandleLostToken, Validation & Low-Allocation Hashing";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 7 — Lock Loss Detection & Low-Allocation Key Hashing",
            "HandleLostToken cooperative abort, zero-alloc ComputeDeterministicLockId, and precondition guards.");

        // PART A: HandleLostToken cooperative abort
        var provider = new InMemoryDistributedLockProvider();
        const string resourceId = "batch:payroll:generate:2026-09";

        var acquireResult = await provider.TryAcquireHandleAsync(resourceId);
        if (acquireResult.IsSuccess)
        {
            var handle = acquireResult.Value;
            await using (handle)
            {
                using var userCts = new CancellationTokenSource();
                using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                    userCts.Token,
                    handle.HandleLostToken);

                var workerTask = Task.Run(async () =>
                {
                    try
                    {
                        for (var step = 1; step <= 10; step++)
                        {
                            linkedCts.Token.ThrowIfCancellationRequested();
                            await Task.Delay(30, linkedCts.Token);
                        }
                    }
                    catch (OperationCanceledException) when (handle.HandleLostToken.IsCancellationRequested)
                    {
                        ConsoleUi.PrintWarning("Worker safely aborted after HandleLostToken cancellation.");
                        DistributedLockMetrics.RecordLockLost(handle.ResourceId, handle.LockId);
                    }
                });

                await Task.Delay(100);
                if (handle is InMemoryDistributedLockProvider.InMemoryLockHandle inMemoryHandle)
                {
                    inMemoryHandle.SimulateLockLoss();
                }

                await workerTask;
            }
        }

        // PART B: AcquireHandleAsync (unbounded and bounded overloads)
        var provider2 = new InMemoryDistributedLockProvider();
        const string blockResource = "batch:payroll:monthly:report";

        var blockingResult = await provider2.AcquireHandleAsync(blockResource);
        if (blockingResult.IsSuccess)
        {
            await using var handle = blockingResult.Value;
            ConsoleUi.PrintSuccess($"AcquireHandleAsync acquired handle for '{handle.ResourceId}' (FencingToken={handle.FencingToken?.ToString(CultureInfo.InvariantCulture) ?? "null"}).");
        }

        var firstHandle = await provider2.TryAcquireHandleAsync(blockResource);
        if (firstHandle.IsSuccess)
        {
            await using var _ = firstHandle.Value;
            var timedResult = await provider2.AcquireHandleAsync(blockResource, TimeSpan.FromMilliseconds(60));
            if (timedResult.IsFailure)
            {
                ConsoleUi.PrintSuccess($"AcquireHandleAsync(timeout=60ms) returned '{timedResult.Error.Code}'.");
            }
        }

        // PART C: Direct Validation & Zero-Allocation Hashing Primitives
        DistributedLockExtensions.ValidateResourceId(resourceId);
        DistributedLockExtensions.ValidateTimeout(TimeSpan.Zero);
        DistributedLockExtensions.ValidateTimeout(Timeout.InfiniteTimeSpan);

        var shortKeyHash = DistributedLockExtensions.ComputeDeterministicLockId(resourceId); // <= 256 UTF-8 bytes (stackalloc path)
        var longKey = new string('k', 512);
        var longKeyHash = DistributedLockExtensions.ComputeDeterministicLockId(longKey); // > 256 UTF-8 bytes (ArrayPool path)
        ConsoleUi.PrintMetric("Short key hash (stackalloc 0 B)", shortKeyHash);
        ConsoleUi.PrintMetric("Long key hash (ArrayPool)", longKeyHash);
        ConsoleUi.PrintMetric("MaxResourceIdByteLength", DistributedLockExtensions.MaxResourceIdByteLength, "bytes");

        ConsoleUi.PrintSuccess("Level 7 completed — HandleLostToken, hashing, and precondition validation verified.");
    }
}
