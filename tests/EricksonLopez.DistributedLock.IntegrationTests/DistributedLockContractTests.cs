// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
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

[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace EricksonLopez.DistributedLock.IntegrationTests;

/// <summary>
/// Reusable contract verification suite validating every normative invariant of
/// <see cref="IDistributedLockProvider"/> and <see cref="IDistributedLockHandle"/> against a live storage engine.
/// </summary>
[Trait("Category", "Integration")]
public sealed class DistributedLockContractTests : IDisposable
{
    private readonly string _dbFilePath;
    private readonly string _connectionString;
    private readonly SqliteDistributedLockProvider _providerA;
    private readonly SqliteDistributedLockProvider _providerB;

    public DistributedLockContractTests()
    {
        _dbFilePath = Path.Combine(Path.GetTempPath(), $"eldl_contract_{Guid.NewGuid():N}.db");
        _connectionString = $"Data Source={_dbFilePath};Mode=ReadWriteCreate;Cache=Shared";

        using (var initConn = new SqliteConnection(_connectionString))
        {
            initConn.Open();
            using var cmd = initConn.CreateCommand();
            cmd.CommandText = "PRAGMA journal_mode=WAL;";
            cmd.ExecuteNonQuery();
        }

        var options = new SqliteLockOptions
        {
            RetryInterval = TimeSpan.FromMilliseconds(15),
            MaxRetryInterval = TimeSpan.FromMilliseconds(80),
            BackoffJitter = true,
            LockTtl = TimeSpan.FromSeconds(15),
            KeepaliveCadence = TimeSpan.FromSeconds(4)
        };

        _providerA = new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connectionString),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            options);

        _providerB = new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connectionString),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            options);
    }

    public void Dispose()
    {
        _providerA.Dispose();
        _providerB.Dispose();
        SqliteConnection.ClearAllPools();
        try
        {
            if (File.Exists(_dbFilePath))
            {
                File.Delete(_dbFilePath);
            }
        }
        catch
        {
            // Ignore transient OS file cleanup delays
        }
    }

    [Fact]
    public async Task Contract01_NonBlockingVsZeroTimeout_DistinguishesAlreadyHeldFromTimeout()
    {
        const string resource = "contract:01:error-discrimination";

        var held = await _providerA.TryAcquireHandleAsync(resource);
        held.IsSuccess.Should().BeTrue();

        await using (held.Value)
        {
            var nonBlocking = await _providerB.TryAcquireHandleAsync(resource);
            nonBlocking.IsFailure.Should().BeTrue();
            nonBlocking.Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);

            var zeroTimeout = await _providerB.TryAcquireHandleAsync(resource, TimeSpan.Zero);
            zeroTimeout.IsFailure.Should().BeTrue();
            zeroTimeout.Error.Should().Be(DistributedLockErrors.Timeout);
        }
    }

    [Fact]
    public async Task Contract02_DeterministicLockId_AndStrictlyMonotonicFencingTokens()
    {
        const string resource = "contract:02:fencing-monotonicity";
        var expectedLockId = DistributedLockExtensions.ComputeDeterministicLockId(resource);

        var first = await _providerA.AcquireHandleAsync(resource);
        first.IsSuccess.Should().BeTrue();
        first.Value.LockId.Should().Be(expectedLockId);
        first.Value.FencingToken.Should().NotBeNull();
        var token1 = first.Value.FencingToken!.Value;
        await first.Value.DisposeAsync();

        var second = await _providerB.AcquireHandleAsync(resource);
        second.IsSuccess.Should().BeTrue();
        second.Value.LockId.Should().Be(expectedLockId);
        second.Value.FencingToken.Should().NotBeNull();
        var token2 = second.Value.FencingToken!.Value;
        await second.Value.DisposeAsync();

        token2.Should().BeGreaterThan(token1);
    }

    [Fact]
    public async Task Contract03AcquireAllAsync_PreventsDeadlocksSharesDeadline_AndEscapesDelimiters()
    {
        var keysForward = new[] { "contract:a+b", "contract:a", "contract:b" };
        var keysReverse = new[] { "contract:b", "contract:a", "contract:a+b" };

        var batch1 = await _providerA.AcquireAllAsync(keysForward, TimeSpan.FromSeconds(3));
        batch1.IsSuccess.Should().BeTrue();
        batch1.Value.ResourceId.Should().Be(@"contract:a+contract:a\+b+contract:b");

        // Contending batch with 150ms shared budget must time out near ~150ms, NOT 3 * 150ms (450ms)
        var sw = System.Diagnostics.Stopwatch.StartNew();
        var contendedBatch = await _providerB.AcquireAllAsync(keysReverse, TimeSpan.FromMilliseconds(150));
        sw.Stop();

        contendedBatch.IsFailure.Should().BeTrue();
        contendedBatch.Error.Should().Be(DistributedLockErrors.Timeout);
        sw.ElapsedMilliseconds.Should().BeLessThan(420);

        await batch1.Value.DisposeAsync();
        // Idempotent second disposal must not throw or corrupt state
        await batch1.Value.DisposeAsync();

        var reacquired = await _providerB.AcquireAllAsync(keysReverse, TimeSpan.FromSeconds(2));
        reacquired.IsSuccess.Should().BeTrue();
        await reacquired.Value.DisposeAsync();
    }

    [Fact]
    public async Task Contract04_ExecuteWithLockAsync_MapsCallerCancellationToCanceled()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(60));

        var result = await _providerA.ExecuteWithLockAsync(
            "contract:04:guarded-cancel",
            TimeSpan.FromSeconds(2),
            async token =>
            {
                await Task.Delay(TimeSpan.FromSeconds(5), token);
                return 99;
            },
            cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.Canceled);

        // Verify lock was deterministically released when delegate canceled
        var check = await _providerB.TryAcquireHandleAsync("contract:04:guarded-cancel");
        check.IsSuccess.Should().BeTrue();
        await check.Value.DisposeAsync();
    }

    [Fact]
    public async Task Contract05_SubSecondLeaseTtl_ExpiresAtMillisecondPrecision()
    {
        using var fastProviderA = new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connectionString),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions { LockTtl = TimeSpan.FromMilliseconds(250), KeepaliveCadence = null });

        using var fastProviderB = new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connectionString),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions { LockTtl = TimeSpan.FromSeconds(5) });

        var lock1 = await fastProviderA.TryAcquireHandleAsync("contract:05:subsecond-ttl");
        lock1.IsSuccess.Should().BeTrue();

        var immediate = await fastProviderB.TryAcquireHandleAsync("contract:05:subsecond-ttl");
        immediate.IsFailure.Should().BeTrue();

        await Task.Delay(380);

        var reclaimed = await fastProviderB.TryAcquireHandleAsync("contract:05:subsecond-ttl");
        reclaimed.IsSuccess.Should().BeTrue("250ms sub-second lease must expire within 380ms without 1-second truncation");
        reclaimed.Value.FencingToken.Should().BeGreaterThan(lock1.Value.FencingToken!.Value);
        await reclaimed.Value.DisposeAsync();
    }

    [Fact]
    public async Task Contract06_TransactionAndSessionInterop_EnforceMutualExclusionAndMonotonicFencing()
    {
        const string resource = "contract:06:tx-session-interop";

        await using var txConn = new SqliteConnection(_connectionString);
        await txConn.OpenAsync();
        await using var tx = (SqliteTransaction)await txConn.BeginTransactionAsync();

        var txHandle = await ((System.Data.IDbTransaction)tx).TryAcquireInTransactionAsync(resource, NullLogger.Instance);
        txHandle.IsSuccess.Should().BeTrue();
        txHandle.Value.FencingToken.Should().BeGreaterThan(0);

        // Session provider cannot acquire while transaction lock row is committed/active
        await tx.CommitAsync();

        var sessionWhileHeld = await _providerB.TryAcquireHandleAsync(resource);
        sessionWhileHeld.IsFailure.Should().BeTrue();

        // Post-commit DisposeAsync releases the lock cleanly without throwing on completed transaction
        await txHandle.Value.DisposeAsync();

        var sessionAfterRelease = await _providerB.TryAcquireHandleAsync(resource);
        sessionAfterRelease.IsSuccess.Should().BeTrue();
        sessionAfterRelease.Value.FencingToken.Should().BeGreaterThan(txHandle.Value.FencingToken!.Value);
        await sessionAfterRelease.Value.DisposeAsync();
    }
}
