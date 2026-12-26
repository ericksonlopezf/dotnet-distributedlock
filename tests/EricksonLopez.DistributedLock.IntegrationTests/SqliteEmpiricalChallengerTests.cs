// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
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

[Trait("Category", "EmpiricalChallenger")]
public sealed class SqliteEmpiricalChallengerTests : IDisposable
{
    private readonly string _dbPath;
    private readonly string _connectionString;

    public SqliteEmpiricalChallengerTests()
    {
        _dbPath = Path.Combine(Path.GetTempPath(), $"sqlite_challenger_{Guid.NewGuid():N}.db");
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
            // Ignore cleanup exceptions on Windows
        }
    }

    private SqliteDistributedLockProvider CreateProvider(SqliteLockOptions? options = null)
    {
        return new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connectionString),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            options ?? new SqliteLockOptions
            {
                CommandTimeoutSeconds = 15,
                RetryInterval = TimeSpan.FromMilliseconds(5),
                BackoffJitter = true
            });
    }

    [Fact]
    public async Task ChallengeFailedAcquisitions_DoNotIncrementSequenceToken_NoTokenExplosion()
    {
        var provider = CreateProvider();
        const string resource = "challenge:token-explosion";

        // Step 1: Contender 1 successfully acquires lock
        var firstAcquire = await provider.TryAcquireHandleAsync(resource);
        firstAcquire.IsSuccess.Should().BeTrue("Initial acquisition must succeed");
        firstAcquire.Value.FencingToken.Should().NotBeNull();
        long token1 = firstAcquire.Value.FencingToken!.Value;

        // Step 2: 50 concurrent contenders make 10 attempts each while lock is held (500 failed attempts total)
        const int contenders = 50;
        const int attemptsPerContender = 10;
        int failedAttemptsCount = 0;

        var tasks = Enumerable.Range(0, contenders).Select(_ => Task.Run(async () =>
        {
            for (int i = 0; i < attemptsPerContender; i++)
            {
                var attempt = await provider.TryAcquireAsync(resource);
                if (attempt.IsFailure)
                {
                    Interlocked.Increment(ref failedAttemptsCount);
                }
            }
        })).ToArray();

        await Task.WhenAll(tasks);
        failedAttemptsCount.Should().Be(contenders * attemptsPerContender, "All 500 attempts while lock is held must fail");

        // Step 3: Directly query the SQLite database to inspect __distributed_lock_sequence table
        await using (var conn = new SqliteConnection(_connectionString))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT COUNT(*), MAX(token) FROM __distributed_lock_sequence;";
            await using var reader = await cmd.ExecuteReaderAsync();
            (await reader.ReadAsync()).Should().BeTrue();
            long rowCount = reader.GetInt64(0);
            long maxToken = reader.GetInt64(1);

            // EMPIRICAL VERIFICATION: Exactly 1 token exists, matching token1. Zero failed attempts generated sequence rows!
            rowCount.Should().Be(1, "Zero rows should have been added by the 500 failed acquisition attempts");
            maxToken.Should().Be(token1, "MAX(token) must match token1; failed attempts must not advance the sequence");
        }

        // Step 4: Contender 1 releases the lock
        await firstAcquire.Value.DisposeAsync();

        // Step 5: Contender 2 acquires the lock
        var secondAcquire = await provider.TryAcquireHandleAsync(resource);
        secondAcquire.IsSuccess.Should().BeTrue("Second acquisition after release must succeed");
        secondAcquire.Value.FencingToken.Should().NotBeNull();
        long token2 = secondAcquire.Value.FencingToken!.Value;

        // EMPIRICAL VERIFICATION: Token advanced strictly by 1 (e.g. from 1 to 2), NOT by 501!
        token2.Should().Be(token1 + 1, "Next fencing token must be strictly token1 + 1; proves zero token explosion");

        await secondAcquire.Value.DisposeAsync();
    }

    [Fact]
    public async Task Challenge_SubSecondMillisecondPrecision_NoPrematureExpirationAcrossSecondBoundary()
    {
        // Provider configured with 1-second TTL without automatic renewal to test boundary expiration
        var provider = CreateProvider(new SqliteLockOptions
        {
            LockTtl = TimeSpan.FromSeconds(1),
            KeepaliveCadence = TimeSpan.Zero // Disable renewal to test raw TTL expiration
        });

        // Run 5 trials at different millisecond alignments
        for (int trial = 1; trial <= 5; trial++)
        {
            string resource = $"challenge:subsecond-ttl-trial-{trial}";

            // Acquire lock
            var firstResult = await provider.TryAcquireAsync(resource);
            firstResult.IsSuccess.Should().BeTrue($"Trial {trial} initial acquisition must succeed");

            // Sleep 400ms (sub-second boundary check)
            await Task.Delay(400);

            // Attempt acquisition by competitor; must FAIL because 400ms < 1000ms TTL
            var competitorEarlyAttempt = await provider.TryAcquireAsync(resource);
            competitorEarlyAttempt.IsFailure.Should().BeTrue(
                $"Trial {trial}: Lock must NOT prematurely expire after only 400ms! (strftime %f sub-second precision check)");

            // Sleep remaining 750ms (total ~1150ms > 1000ms TTL)
            await Task.Delay(750);

            // Attempt acquisition by competitor; must SUCCEED because lock expired
            var competitorExpiredReclaim = await provider.TryAcquireAsync(resource);
            competitorExpiredReclaim.IsSuccess.Should().BeTrue(
                $"Trial {trial}: Competitor must successfully reclaim orphaned lock after TTL expired (>1000ms)");

            await competitorExpiredReclaim.Value.DisposeAsync();
        }
    }

    [Fact]
    public async Task ChallengeConcurrentInitialization_100Contenders_NoUnhandledSqliteBusy()
    {
        // Unique brand-new DB file where tables do not exist yet
        string freshDbPath = Path.Combine(Path.GetTempPath(), $"fresh_init_{Guid.NewGuid():N}.db");
        string freshConnString = $"Data Source={freshDbPath};Cache=Shared;Mode=ReadWriteCreate;";

        try
        {
            using (var initConn = new SqliteConnection(freshConnString))
            {
                initConn.Open();
                using var pragmaCmd = initConn.CreateCommand();
                pragmaCmd.CommandText = "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;";
                pragmaCmd.ExecuteNonQuery();
            }

            var provider = new SqliteDistributedLockProvider(
                () => new SqliteConnection(freshConnString),
                NullLogger<SqliteDistributedLockProvider>.Instance,
                new SqliteLockOptions
                {
                    CommandTimeoutSeconds = 15,
                    RetryInterval = TimeSpan.FromMilliseconds(5),
                    BackoffJitter = true
                });

            const int contenders = 100;
            var barrier = new AdversarialTests.MutualExclusionDetector();
            var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var tasks = Enumerable.Range(0, contenders).Select(id => Task.Run(async () =>
            {
                await startGate.Task.ConfigureAwait(false);
                // Each task acquires its own distinct resource concurrently, forcing concurrent EnsureTableCreatedAsync
                string res = $"res:init-race-{id}";
                var result = await provider.TryAcquireAsync(res, TimeSpan.FromSeconds(5));
                if (result.IsSuccess)
                {
                    await using (result.Value)
                    {
                        await Task.Delay(2);
                    }
                }
                return result.IsSuccess;
            })).ToArray();

            // Release all 100 tasks simultaneously
            startGate.TrySetResult();
            var results = await Task.WhenAll(tasks);

            // All or vast majority should succeed; zero unhandled exceptions
            results.Count(s => s).Should().BeGreaterThan(80, "Vast majority of un-contended resource acquisitions must succeed");
        }
        finally
        {
            try { if (File.Exists(freshDbPath)) File.Delete(freshDbPath); } catch { }
        }
    }

    [Fact]
    public async Task ChallengeHighChurnThrashing_50TasksZeroDoubleOwnership_PruningKeepsTableBounded()
    {
        var provider = CreateProvider(new SqliteLockOptions
        {
            CommandTimeoutSeconds = 15,
            RetryInterval = TimeSpan.FromMilliseconds(5),
            BackoffJitter = true
        });

        const string resource = "challenge:thrashing-churn";
        var detector = new AdversarialTests.MutualExclusionDetector();
        const int contenders = 50;

        var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var tasks = Enumerable.Range(0, contenders).Select(_ => Task.Run(async () =>
        {
            await startGate.Task.ConfigureAwait(false);

            // Perform 3 rounds of acquire, critical section, release per task = 150 acquisitions under extreme churn
            for (int round = 0; round < 3; round++)
            {
                var lockResult = await provider.TryAcquireAsync(resource, TimeSpan.FromSeconds(5));
                if (lockResult.IsSuccess)
                {
                    await using (lockResult.Value)
                    {
                        await detector.ExecuteCriticalSectionAsync(async () =>
                        {
                            await Task.Delay(2);
                        });
                    }
                }
            }
        })).ToArray();

        startGate.TrySetResult();
        await Task.WhenAll(tasks);

        // EMPIRICAL VERIFICATION 1: STRICT MUTUAL EXCLUSION (0 double ownership)
        detector.AssertMutualExclusion();
        detector.PeakOwners.Should().BeInRange(0, 1, "Zero double ownership permitted under 50-task churn");
        detector.TotalEntered.Should().BeGreaterThan(20, "Significant number of critical sections entered");

        // EMPIRICAL VERIFICATION 2: TABLE PRUNING BOUNDEDNESS
        await using (var conn = new SqliteConnection(_connectionString))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT COUNT(*), MAX(token) FROM __distributed_lock_sequence;";
            await using var reader = await cmd.ExecuteReaderAsync();
            (await reader.ReadAsync()).Should().BeTrue();
            long rowCount = reader.GetInt64(0);
            long maxToken = reader.GetInt64(1);

            // Table row count must be bounded <= 110 due to pruning logic (token < fencingToken - 100)
            rowCount.Should().BeLessThanOrEqualTo(110, "Sequence table must remain strictly bounded by pruning");
        }
    }
}
