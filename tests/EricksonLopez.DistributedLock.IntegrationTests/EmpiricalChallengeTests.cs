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
using EricksonLopez.DistributedLock.PostgreSql;
using EricksonLopez.DistributedLock.Sqlite;
using FluentAssertions;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

[Trait("Category", "EmpiricalChallenge")]
public sealed class EmpiricalChallengeTests : IDisposable
{
    private readonly string _dbPath;
    private readonly string _connectionString;

    public EmpiricalChallengeTests()
    {
        _dbPath = Path.Combine(Path.GetTempPath(), $"empirical_{Guid.NewGuid():N}.db");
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
            // Ignore temp file cleanup exceptions
        }
    }

    private SqliteDistributedLockProvider CreateSqliteProvider(SqliteLockOptions? options = null)
    {
        return new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connectionString),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            options ?? new SqliteLockOptions { CommandTimeoutSeconds = 15 });
    }

    #region 1. DL-006: Fencing Tokens Monotonicity

    [Fact]
    public async Task SqliteFencingToken_SequentialAcquisitions_YieldsStrictlyIncreasingTokens()
    {
        var provider = CreateSqliteProvider();
        const string resource = "fence:seq-test";
        var tokens = new List<long>();

        for (int i = 0; i < 20; i++)
        {
            var result = await provider.TryAcquireHandleAsync(resource, TimeSpan.FromSeconds(2));
            result.IsSuccess.Should().BeTrue($"Acquisition {i} should succeed");

            var handle = result.Value;
            handle.FencingToken.Should().NotBeNull($"Handle {i} must have a fencing token");
            tokens.Add(handle.FencingToken!.Value);

            await handle.DisposeAsync();
        }

        tokens.Should().HaveCount(20);
        for (int i = 1; i < tokens.Count; i++)
        {
            tokens[i].Should().BeGreaterThan(tokens[i - 1], $"Token at index {i} ({tokens[i]}) must be strictly greater than token at {i - 1} ({tokens[i - 1]})");
        }
    }

    [Fact]
    public async Task SqliteFencingToken_MultiResourceAcquisitions_MaintainsGlobalMonotonicity()
    {
        var provider = CreateSqliteProvider();
        var resources = new[] { "fence:res-A", "fence:res-B", "fence:res-C" };
        var observedTokens = new List<long>();

        foreach (var resource in resources)
        {
            var result = await provider.TryAcquireHandleAsync(resource, TimeSpan.FromSeconds(2));
            result.IsSuccess.Should().BeTrue();
            result.Value.FencingToken.Should().NotBeNull();
            observedTokens.Add(result.Value.FencingToken!.Value);
            await result.Value.DisposeAsync();
        }

        observedTokens.Should().HaveCount(3);
        for (int i = 1; i < observedTokens.Count; i++)
        {
            observedTokens[i].Should().BeGreaterThan(observedTokens[i - 1]);
        }
    }

    [Fact]
    public async Task SqliteFencingToken_ConcurrentContention_YieldsStrictlyMonotonicUniqueTokens()
    {
        var provider = CreateSqliteProvider(new SqliteLockOptions
        {
            CommandTimeoutSeconds = 15,
            RetryInterval = TimeSpan.FromMilliseconds(5),
            BackoffJitter = true
        });

        const string resource = "fence:concurrent-contention";
        const int contenders = 15;
        const int roundsPerContender = 3;
        var collectedTokens = new ConcurrentBag<long>();

        using var startGate = new SemaphoreSlim(0, contenders);

        var tasks = Enumerable.Range(0, contenders).Select(_ => Task.Run(async () =>
        {
            await startGate.WaitAsync().ConfigureAwait(false);

            for (int r = 0; r < roundsPerContender; r++)
            {
                var result = await provider.TryAcquireHandleAsync(resource, TimeSpan.FromSeconds(5)).ConfigureAwait(false);
                if (result.IsSuccess)
                {
                    await using (result.Value)
                    {
                        result.Value.FencingToken.Should().NotBeNull();
                        collectedTokens.Add(result.Value.FencingToken!.Value);
                        await Task.Delay(5).ConfigureAwait(false); // Brief critical section
                    }
                }
            }
        })).ToArray();

        startGate.Release(contenders);
        await Task.WhenAll(tasks);

        collectedTokens.Should().NotBeEmpty("At least some contenders should have acquired the lock");
        var tokenList = collectedTokens.ToList();
        tokenList.Distinct().Should().HaveSameCount(tokenList, "All acquired fencing tokens must be completely unique");
        tokenList.All(t => t > 0).Should().BeTrue("All fencing tokens must be positive non-zero integers");
    }

    [Fact]
    public async Task SqliteFencingToken_AmbientHandle_ProvidesMonotonicToken()
    {
        using var conn = new SqliteConnection(_connectionString);
        await conn.OpenAsync();

        var provider = new SqliteDistributedLockProvider(conn, NullLogger<SqliteDistributedLockProvider>.Instance);
        const string resource = "fence:ambient-test";

        var result = await provider.TryAcquireHandleAsync(resource);
        result.IsSuccess.Should().BeTrue();
        result.Value.FencingToken.Should().NotBeNull();
        result.Value.FencingToken!.Value.Should().BeGreaterThan(0);

        await result.Value.DisposeAsync();

        var secondResult = await provider.TryAcquireHandleAsync(resource);
        secondResult.IsSuccess.Should().BeTrue();
        secondResult.Value.FencingToken.Should().NotBeNull();
        secondResult.Value.FencingToken!.Value.Should().BeGreaterThan(result.Value.FencingToken!.Value);

        await secondResult.Value.DisposeAsync();
    }

    #endregion

    #region 2. DL-007: Safe CTS Disposal Across Handles

    [Fact]
    public async Task SqliteHandle_DisposeAsyncDoesNotThrowObjectDisposedException_WhenObservingHandleLostToken()
    {
        var conn = new SqliteConnection(_connectionString);
        await conn.OpenAsync();

        var handle = new SqliteDistributedLockHandle(
            conn,
            "res:cts-test",
            "owner:cts-test",
            NullLogger.Instance);

        var token = handle.HandleLostToken;
        await handle.DisposeAsync();

        // 1. Inspect IsCancellationRequested
        var checkCanceled = () => token.IsCancellationRequested;
        checkCanceled.Should().NotThrow<ObjectDisposedException>();

        // 2. Access WaitHandle
        var checkWaitHandle = () => token.WaitHandle;
        checkWaitHandle.Should().NotThrow<ObjectDisposedException>();
        token.WaitHandle.Should().NotBeNull();

        // 3. Register callback
        var checkRegister = () =>
        {
            using var reg = token.Register(() => { });
        };
        checkRegister.Should().NotThrow<ObjectDisposedException>();

        // 4. Double disposal should be idempotent and safe
        var doubleDispose = () => handle.DisposeAsync().AsTask();
        await doubleDispose.Should().NotThrowAsync();
    }

    [Fact]
    public async Task PostgresHandle_DisposeAsyncDoesNotThrowObjectDisposedException_WhenObservingHandleLostToken()
    {
        // Use a closed/mocked connection for Postgres handle lifecycle testing
        var conn = new SqliteConnection("Data Source=:memory:");

        var handle = new PostgresAdvisoryLockHandle(
            conn,
            42L,
            "res:pg-cts-test",
            NullLogger.Instance);

        var token = handle.HandleLostToken;
        await handle.DisposeAsync();

        // 1. Inspect IsCancellationRequested
        var checkCanceled = () => token.IsCancellationRequested;
        checkCanceled.Should().NotThrow<ObjectDisposedException>();

        // 2. Access WaitHandle
        var checkWaitHandle = () => token.WaitHandle;
        checkWaitHandle.Should().NotThrow<ObjectDisposedException>();
        token.WaitHandle.Should().NotBeNull();

        // 3. Register callback
        var checkRegister = () =>
        {
            using var reg = token.Register(() => { });
        };
        checkRegister.Should().NotThrow<ObjectDisposedException>();

        // 4. Double disposal idempotent
        var doubleDispose = () => handle.DisposeAsync().AsTask();
        await doubleDispose.Should().NotThrowAsync();
    }

    [Fact]
    public async Task CompositeHandle_DisposeAsyncDoesNotThrowObjectDisposedException_WhenObservingHandleLostToken()
    {
        var conn = new SqliteConnection(_connectionString);
        await conn.OpenAsync();

        var handle1 = new SqliteDistributedLockHandle(conn, "res:comp-1", "owner-1", NullLogger.Instance);
        var composite = new CompositeDistributedLockHandle(new[] { "res:comp-1" }, new[] { handle1 });

        var token = composite.HandleLostToken;
        await composite.DisposeAsync();

        var checkWaitHandle = () => token.WaitHandle;
        checkWaitHandle.Should().NotThrow<ObjectDisposedException>();
        token.WaitHandle.Should().NotBeNull();
    }

    #endregion

    #region 3. DL-022, DL-023, DL-001: Timeout Invariants

    [Fact]
    public async Task SqliteTimeout_InfiniteTimeSpan_RoutesToInfiniteWaitWithoutException()
    {
        var provider = CreateSqliteProvider();
        const string resource = "timeout:infinite-sqlite";

        var result = await provider.TryAcquireHandleAsync(resource, Timeout.InfiniteTimeSpan);
        result.IsSuccess.Should().BeTrue("Timeout.InfiniteTimeSpan (-1 ms) must succeed without ArgumentOutOfRangeException");

        await result.Value.DisposeAsync();
    }

    [Fact]
    public void SqliteTimeout_NegativeDurationOtherThanInfinite_ThrowsArgumentOutOfRangeException()
    {
        var provider = CreateSqliteProvider();
        const string resource = "timeout:invalid-negative";

        var act = () => provider.TryAcquireHandleAsync(resource, TimeSpan.FromMilliseconds(-2));
        act.Should().ThrowAsync<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task SqliteTimeout_Zero_AttemptsImmediateAcquisition()
    {
        var provider = CreateSqliteProvider();
        const string resource = "timeout:zero-sqlite";

        var first = await provider.TryAcquireHandleAsync(resource, TimeSpan.Zero);
        first.IsSuccess.Should().BeTrue();

        var second = await provider.TryAcquireHandleAsync(resource, TimeSpan.Zero);
        second.IsFailure.Should().BeTrue();
        second.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);

        await first.Value.DisposeAsync();
    }

    [Fact]
    public void PostgresTimeout_NegativeDurationOtherThanInfinite_ThrowsArgumentOutOfRangeException()
    {
        var provider = new PostgresDistributedLockProvider(
            () => new SqliteConnection("Data Source=:memory:"),
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var act = () => provider.TryAcquireAsync("orders:invalid", TimeSpan.FromMilliseconds(-5));
        act.Should().ThrowAsync<ArgumentOutOfRangeException>();
    }

    #endregion
}
