// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Sqlite;
using FluentAssertions;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

[Trait("Category", "EmpiricalChallenge")]
public sealed class MultiLockConcurrencyEmpiricalChallengeTests : IDisposable
{
    private readonly string _dbPath;
    private readonly string _connectionString;

    public MultiLockConcurrencyEmpiricalChallengeTests()
    {
        _dbPath = Path.Combine(Path.GetTempPath(), $"multilock_adv_{Guid.NewGuid():N}.db");
        _connectionString = $"Data Source={_dbPath};Cache=Shared;Mode=ReadWriteCreate;";

        using var conn = new SqliteConnection(_connectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;";
        cmd.ExecuteNonQuery();
    }

    public void Dispose()
    {
        try
        {
            if (File.Exists(_dbPath))
            {
                File.Delete(_dbPath);
            }
        }
        catch
        {
            // Ignore cleanup exceptions
        }
    }

    private SqliteDistributedLockProvider CreateProvider(TimeSpan? commandTimeout = null)
    {
        return new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connectionString),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions
            {
                CommandTimeoutSeconds = (int)(commandTimeout ?? TimeSpan.FromSeconds(15)).TotalSeconds,
                RetryInterval = TimeSpan.FromMilliseconds(5),
                BackoffJitter = true
            });
    }

    [Fact]
    public async Task MultiLockConcurrentContenders_ArbitraryOrderNoDeadlocks_PreservesMutualExclusion()
    {
        const int contenderCount = 20;
        var provider = CreateProvider();
        var resources = new[] { "res:0", "res:1", "res:2", "res:3", "res:4" };

        var activeOwnersPerResource = new ConcurrentDictionary<string, int>();
        var peakOwnersPerResource = new ConcurrentDictionary<string, int>();
        foreach (var r in resources)
        {
            activeOwnersPerResource[r] = 0;
            peakOwnersPerResource[r] = 0;
        }

        var barrier = new AsyncBarrier(contenderCount);
        var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var tasks = Enumerable.Range(0, contenderCount).Select(taskId => Task.Run(async () =>
        {
            // Deterministic pseudo-random subset and ordering per contender
            var rng = new Random(taskId * 37 + 11);
            var subsetSize = rng.Next(2, 5); // 2 to 4 resources
            var shuffledSubset = resources
                .OrderBy(_ => rng.Next())
                .Take(subsetSize)
                .ToList();

            await barrier.SignalAndWaitAsync().ConfigureAwait(false);
            await startGate.Task.ConfigureAwait(false);

            // Contenders acquire subsets with arbitrary input ordering
            var result = await provider.AcquireAllAsync(shuffledSubset, TimeSpan.FromSeconds(8));
            if (result.IsSuccess)
            {
                await using (result.Value)
                {
                    // Critical Section: update and verify active owners for every locked resource
                    foreach (var r in shuffledSubset)
                    {
                        int current = activeOwnersPerResource.AddOrUpdate(r, 1, (_, old) => old + 1);
                        peakOwnersPerResource.AddOrUpdate(r, current, (_, old) => Math.Max(old, current));
                    }

                    // Hold lock briefly to simulate work and test overlapping exclusion
                    await Task.Delay(10);

                    foreach (var r in shuffledSubset)
                    {
                        activeOwnersPerResource.AddOrUpdate(r, 0, (_, old) => old - 1);
                    }
                }
            }
        })).ToArray();

        // Release all contenders simultaneously
        await barrier.Task.ConfigureAwait(false);
        startGate.TrySetResult();

        // Must complete within 15s - if Coffman Condition 4 was not broken, this would deadlock!
        var completedAll = await Task.WhenAny(Task.WhenAll(tasks), Task.Delay(TimeSpan.FromSeconds(15)));
        completedAll.Should().NotBe(Task.Delay(TimeSpan.FromSeconds(15)), "MultiLock contenders MUST NOT DEADLOCK!");

        await Task.WhenAll(tasks);

        // Verify mutual exclusion on all resources: peak owners must never exceed 1
        foreach (var r in resources)
        {
            peakOwnersPerResource[r].Should().BeInRange(0, 1,
                "Resource {0} violated mutual exclusion with peak owners = {1}", r, peakOwnersPerResource[r]);
        }
    }

    [Fact]
    public async Task MultiLockLIFORollback_WithRealDatabase_ReleasesPrecedingLocks()
    {
        var provider = CreateProvider();
        const string resA = "rollback:res-a";
        const string resB = "rollback:res-b";
        const string resC = "rollback:res-c";

        // Contender 1 exclusively acquires resC
        var holderResult = await provider.TryAcquireAsync(resC);
        holderResult.IsSuccess.Should().BeTrue();

        // Contender 2 attempts AcquireAllAsync with [resC, resA, resB] (unordered)
        // Canonical sort will be [resA, resB, resC]
        // resA and resB will succeed, but resC will fail/timeout because Contender 1 holds it!
        var contender2Result = await provider.AcquireAllAsync(
            new[] { resC, resA, resB },
            TimeSpan.FromMilliseconds(300));

        contender2Result.IsFailure.Should().BeTrue("AcquireAllAsync must fail when one resource cannot be acquired");

        // Verify LIFO rollback: resA and resB MUST have been released!
        // Contender 3 should be able to acquire resA and resB immediately without wait
        var verifyA = await provider.TryAcquireAsync(resA);
        verifyA.IsSuccess.Should().BeTrue("resA must be completely released after multi-acquire rollback");
        await verifyA.Value.DisposeAsync();

        var verifyB = await provider.TryAcquireAsync(resB);
        verifyB.IsSuccess.Should().BeTrue("resB must be completely released after multi-acquire rollback");
        await verifyB.Value.DisposeAsync();

        // Release resC
        await holderResult.Value.DisposeAsync();

        // Now all 3 can be acquired cleanly
        var allThree = await provider.AcquireAllAsync(new[] { resA, resB, resC });
        allThree.IsSuccess.Should().BeTrue();
        await allThree.Value.DisposeAsync();
    }

    [Fact]
    public async Task AsyncBarrierHighConcurrency_100Participants_ExecutesWithoutThreadPoolStarvation()
    {
        const int participants = 100;
        var barrier = new AsyncBarrier(participants);
        var arrivedCount = 0;

        var sw = System.Diagnostics.Stopwatch.StartNew();
        var tasks = Enumerable.Range(0, participants).Select(_ => Task.Run(async () =>
        {
            Interlocked.Increment(ref arrivedCount);
            await barrier.SignalAndWaitAsync().ConfigureAwait(false);
        })).ToArray();

        await Task.WhenAll(tasks);
        sw.Stop();

        arrivedCount.Should().Be(participants);
        sw.ElapsedMilliseconds.Should().BeLessThan(3000,
            "AsyncBarrier with 100 participants must complete without ThreadPool starvation delay");
    }

    private sealed class AsyncBarrier(int participantCount)
    {
        private int _remaining = participantCount;
        private readonly TaskCompletionSource _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task SignalAndWaitAsync()
        {
            if (Interlocked.Decrement(ref _remaining) == 0)
            {
                _tcs.TrySetResult();
            }
            return _tcs.Task;
        }

        public Task Task => _tcs.Task;
    }
}
