// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics.Metrics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Sqlite;
using FluentAssertions;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace EricksonLopez.DistributedLock.Sqlite.Tests;

public sealed class SqliteForensicRemediationTests : IDisposable
{
    private readonly string _dbPath;
    private readonly string _connStr;

    public SqliteForensicRemediationTests()
    {
        _dbPath = Path.Combine(Path.GetTempPath(), $"eldl_sqlite_unit_{Guid.NewGuid():N}.db");
        _connStr = $"Data Source={_dbPath};Mode=ReadWriteCreate;Cache=Shared";
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try
        {
            if (File.Exists(_dbPath))
            {
                File.Delete(_dbPath);
            }
        }
        catch
        {
            // Ignore temp file cleanup delay
        }
    }

    [Fact]
    public void SqliteLockOptions_Validate_RejectsOutOfRangeValues()
    {
        new SqliteLockOptions { CommandTimeoutSeconds = -1 }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*negative*");
        new SqliteLockOptions { LockTtl = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*1 millisecond*");
        new SqliteLockOptions { RetryInterval = TimeSpan.FromMilliseconds(-1) }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*negative*");
        new SqliteLockOptions { MaxRetryInterval = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*greater than*");
        new SqliteLockOptions { LockTtl = TimeSpan.FromSeconds(5), KeepaliveCadence = TimeSpan.FromSeconds(5) }
            .Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*strictly less*");
        new SqliteLockOptions { CommandTimeoutSeconds = 0, LockTtl = TimeSpan.FromMilliseconds(1), KeepaliveCadence = TimeSpan.Zero, RetryInterval = TimeSpan.Zero, MaxRetryInterval = TimeSpan.FromMilliseconds(1) }
            .Invoking(o => o.Validate()).Should().NotThrow();

        IServiceCollection nullSc = null!;
        Action actNull = () => nullSc.AddSqliteDistributedLock(() => new SqliteConnection(_connStr));
        actNull.Should().Throw<ArgumentNullException>();
        new ServiceCollection().Invoking(s => s.AddSqliteDistributedLock(() => new SqliteConnection(_connStr), o => o.LockTtl = TimeSpan.Zero)).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task ProviderDispose_IsIdempotent_AndSubsequentCallsThrowObjectDisposedException()
    {
        var provider = new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connStr),
            NullLogger<SqliteDistributedLockProvider>.Instance);

        provider.Dispose();
        provider.Dispose();

        await provider.Invoking(p => p.TryAcquireHandleAsync("disposed:res")).Should().ThrowAsync<ObjectDisposedException>();
        await provider.Invoking(p => p.TryAcquireHandleAsync("disposed:res", TimeSpan.FromSeconds(1))).Should().ThrowAsync<ObjectDisposedException>();
        await provider.Invoking(p => p.AcquireHandleAsync("disposed:res")).Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task LegacySchemaWithoutFencingTokenColumn_DefaultScenario_MigratesAutomaticallyViaAlterTable()
    {
        // Pre-create legacy table WITHOUT fencing_token column
        await using (var legacyConn = new SqliteConnection(_connStr))
        {
            await legacyConn.OpenAsync();
            await using var cmd = legacyConn.CreateCommand();
            cmd.CommandText = """
                CREATE TABLE __distributed_locks (
                    resource_id TEXT PRIMARY KEY,
                    owner_id TEXT NOT NULL,
                    acquired_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL
                );
                """;
            await cmd.ExecuteNonQueryAsync();
        }

        using var provider = new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connStr),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions { LockTtl = TimeSpan.FromSeconds(10), KeepaliveCadence = null });

        var res = await provider.TryAcquireHandleAsync("sqlite:legacy-migrated");
        res.IsSuccess.Should().BeTrue();
        res.Value.FencingToken.Should().Be(1L);
        await res.Value.DisposeAsync();
    }

    [Fact]
    public async Task DroppedTableAtRuntime_DefaultScenario_AutomaticallyRecoversAndRecreatesSchema()
    {
        using var provider = new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connStr),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions { KeepaliveCadence = null });

        var first = await provider.TryAcquireHandleAsync("sqlite:drop-recover");
        first.IsSuccess.Should().BeTrue();
        await first.Value.DisposeAsync();

        // Drop __distributed_locks while provider already marked _initializedDataSources
        await using (var dropConn = new SqliteConnection(_connStr))
        {
            await dropConn.OpenAsync();
            await using var cmd = dropConn.CreateCommand();
            cmd.CommandText = "DROP TABLE __distributed_locks;";
            await cmd.ExecuteNonQueryAsync();
        }

        var recovered = await provider.TryAcquireHandleAsync("sqlite:drop-recover");
        recovered.IsSuccess.Should().BeTrue();
        await recovered.Value.DisposeAsync();
    }

    [Fact]
    public async Task RealSqlite_BackgroundRenewalAndPreemptedLeaseLoss_TriggerHandleLostTokenAndZeroRowDeleteWarning()
    {
        using var provider = new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connStr),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions
            {
                LockTtl = TimeSpan.FromMilliseconds(550),
                KeepaliveCadence = TimeSpan.FromMilliseconds(45)
            });

        var res = await provider.AcquireAsync("sqlite:renew-and-lose", TimeSpan.FromSeconds(2));
        res.IsSuccess.Should().BeTrue();

        var handleResult = await provider.AcquireHandleAsync("sqlite:renew-live", TimeSpan.FromSeconds(2));
        handleResult.IsSuccess.Should().BeTrue();
        var handle = handleResult.Value;

        // Wait across multiple 45ms renewal ticks (> 550ms original TTL) -> lease stays alive!
        await Task.Delay(660);
        handle.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        // Simulate catastrophic external deletion of the row -> next renewal tick sees 0 rows and cancels HandleLostToken!
        await using (var adminConn = new SqliteConnection(_connStr))
        {
            await adminConn.OpenAsync();
            await using var delCmd = adminConn.CreateCommand();
            delCmd.CommandText = "DELETE FROM __distributed_locks WHERE resource_id = 'sqlite:renew-live';";
            await delCmd.ExecuteNonQueryAsync();
        }

        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!handle.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 1000)
        {
            await Task.Delay(20);
        }

        handle.HandleLostToken.IsCancellationRequested.Should().BeTrue();

        // Disposing after row was externally deleted exercises the deletedRows == 0 warning branch cleanly
        await handle.DisposeAsync();
        await res.Value.DisposeAsync();
    }

    [Fact]
    public async Task RealSqlite_TransactionLockExtensionsPostCommitReleaseAndAcquireRetry_Succeed()
    {
        await using var conn1 = new SqliteConnection(_connStr);
        await conn1.OpenAsync();
        await using var tx1 = (SqliteTransaction)await conn1.BeginTransactionAsync();

        var lock1 = await ((IDbTransaction)tx1).TryAcquireInTransactionAsync("sqlite:tx-real", NullLogger.Instance);
        lock1.IsSuccess.Should().BeTrue();
        lock1.Value.FencingToken.Should().BeGreaterThan(0);
        await tx1.CommitAsync();

        // Contending transaction cannot acquire before post-commit handle release, then succeeds via AcquireInTransactionAsync after release
        await using (var connContend = new SqliteConnection(_connStr))
        {
            await connContend.OpenAsync();
            await using var txContend = (SqliteTransaction)await connContend.BeginTransactionAsync();
            var contended = await ((IDbTransaction)txContend).TryAcquireInTransactionAsync("sqlite:tx-real", NullLogger.Instance);
            contended.Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            await txContend.RollbackAsync();
        }

        await lock1.Value.DisposeAsync();

        await using var conn2 = new SqliteConnection(_connStr);
        await conn2.OpenAsync();
        await using var tx2 = (SqliteTransaction)await conn2.BeginTransactionAsync();

        var lock2 = await ((IDbTransaction)tx2).AcquireInTransactionAsync("sqlite:tx-real", NullLogger.Instance);
        lock2.IsSuccess.Should().BeTrue();
        lock2.Value.FencingToken.Should().BeGreaterThan(lock1.Value.FencingToken!.Value);
        lock2.Value.LockId.Should().Be(DistributedLockExtensions.ComputeDeterministicLockId("sqlite:tx-real"));
        await tx2.CommitAsync();
        await lock2.Value.DisposeAsync();
    }

    [Fact]
    public async Task RealSqlite_AmbientPollingSequencePruningKeepaliveClosedAndCancellation_CoverAllBranches()
    {
        // 1. DI registration with configureOptions
        var services = new ServiceCollection();
        services.AddSingleton<ILogger<SqliteDistributedLockProvider>>(NullLogger<SqliteDistributedLockProvider>.Instance);
        services.AddSqliteDistributedLock(() => new SqliteConnection(_connStr), o => o.CommandTimeoutSeconds = 20);
        using var sp = services.BuildServiceProvider();
        sp.GetRequiredService<IDistributedLockProvider>().Should().BeOfType<SqliteDistributedLockProvider>();

        // 2. Ambient real SqliteConnection polling (success, timeout, pre-cancellation, in-flight cancellation, double-dispose)
        await using var holderConn = new SqliteConnection(_connStr);
        await holderConn.OpenAsync();
        using var ambientHolder = new SqliteDistributedLockProvider(
            holderConn,
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions { LockTtl = TimeSpan.FromSeconds(10), RetryInterval = TimeSpan.FromMilliseconds(10), MaxRetryInterval = TimeSpan.FromMilliseconds(30) });

        var held = await ambientHolder.TryAcquireHandleAsync("sqlite:amb-poll");
        held.IsSuccess.Should().BeTrue();
        held.Value.ResourceId.Should().Be("sqlite:amb-poll");
        held.Value.LockId.Should().NotBe(0);
        held.Value.HandleLostToken.CanBeCanceled.Should().BeFalse();
        held.Value.FencingToken.Should().BeGreaterThan(0);

        await using var contenderConn = new SqliteConnection(_connStr);
        await contenderConn.OpenAsync();
        using var ambientContender = new SqliteDistributedLockProvider(
            contenderConn,
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions { LockTtl = TimeSpan.FromSeconds(10), RetryInterval = TimeSpan.FromMilliseconds(10), MaxRetryInterval = TimeSpan.FromMilliseconds(25) });

        var timedOut = await ambientContender.TryAcquireHandleAsync("sqlite:amb-poll", TimeSpan.FromMilliseconds(45));
        timedOut.Error.Should().Be(DistributedLockErrors.Timeout);

        using var preCanceled = new CancellationTokenSource();
        await preCanceled.CancelAsync();
        (await ambientContender.TryAcquireHandleAsync("sqlite:amb-poll", TimeSpan.FromSeconds(1), preCanceled.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        using var inflightCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(35));
        (await ambientContender.AcquireHandleAsync("sqlite:amb-poll", inflightCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        // Release holder and acquire via ambient PollAcquireAsync + InfiniteTimeSpan
        await held.Value.DisposeAsync();
        await held.Value.DisposeAsync();

        var ambAcquired = await ambientContender.AcquireHandleAsync("sqlite:amb-poll", Timeout.InfiniteTimeSpan);
        ambAcquired.IsSuccess.Should().BeTrue();
        await ambAcquired.Value.DisposeAsync();

        // 3. Session PollAcquireAsync timeout + AcquireAsync failure + sequence pruning (> 100 tokens & token % 32 == 0 GC)
        using var sessionProvider = new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connStr),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions { LockTtl = TimeSpan.FromSeconds(10), KeepaliveCadence = null, RetryInterval = TimeSpan.FromMilliseconds(10), MaxRetryInterval = TimeSpan.FromMilliseconds(20) });

        var sHold = await sessionProvider.AcquireAsync("sqlite:sess-to", Timeout.InfiniteTimeSpan);
        sHold.IsSuccess.Should().BeTrue();
        var sFail = await sessionProvider.AcquireAsync("sqlite:sess-to", TimeSpan.FromMilliseconds(30));
        sFail.Error.Should().Be(DistributedLockErrors.Timeout);
        await sHold.Value.DisposeAsync();

        // Seed sequence table directly to exercise token % 32 == 0 expired-row GC and token > 100 sequence pruning in <10ms
        await using (var seedConn = new SqliteConnection(_connStr))
        {
            await seedConn.OpenAsync();
            await using var seedCmd = seedConn.CreateCommand();
            seedCmd.CommandText = "INSERT INTO __distributed_lock_sequence (token, resource_id, acquired_at) VALUES (31, 'seed31', '2026-01-01T00:00:00.000Z');";
            await seedCmd.ExecuteNonQueryAsync();
        }

        var gc32 = await sessionProvider.TryAcquireHandleAsync("sqlite:prune-seq");
        gc32.IsSuccess.Should().BeTrue();
        gc32.Value.FencingToken.Should().Be(32L);
        await gc32.Value.DisposeAsync();

        await using (var seedConn2 = new SqliteConnection(_connStr))
        {
            await seedConn2.OpenAsync();
            await using var seedCmd2 = seedConn2.CreateCommand();
            seedCmd2.CommandText = "INSERT INTO __distributed_lock_sequence (token, resource_id, acquired_at) VALUES (105, 'seed105', '2026-01-01T00:00:00.000Z');";
            await seedCmd2.ExecuteNonQueryAsync();
        }

        var pruned106 = await sessionProvider.TryAcquireHandleAsync("sqlite:prune-seq");
        pruned106.IsSuccess.Should().BeTrue();
        pruned106.Value.FencingToken.Should().Be(106L);
        await pruned106.Value.DisposeAsync();

        // 4. Handle closed-connection renewal & invalid LockTtl guard & transaction pre/in-flight cancellation
        await using var closedConn = new SqliteConnection(_connStr);
        var badTtlAct = () => new SqliteDistributedLockHandle(closedConn, "r", "o", NullLogger.Instance, TimeSpan.Zero);
        badTtlAct.Should().Throw<ArgumentOutOfRangeException>();

        var closedHandle = new SqliteDistributedLockHandle(closedConn, "sqlite:closed-ka", "o", NullLogger.Instance, TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(20), 10);
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!closedHandle.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 1000)
        {
            await Task.Delay(15);
        }

        closedHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await closedHandle.DisposeAsync();
        await closedHandle.DisposeAsync();

        await using var txConn = new SqliteConnection(_connStr);
        await txConn.OpenAsync();
        await using var tx = (SqliteTransaction)await txConn.BeginTransactionAsync();
        (await ((IDbTransaction)tx).TryAcquireInTransactionAsync("sqlite:tx-pre", NullLogger.Instance, preCanceled.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
        (await ((IDbTransaction)tx).AcquireInTransactionAsync("sqlite:tx-pre", NullLogger.Instance, preCanceled.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        // 5. Real SQLite rollback on mid-transaction sequence failure + in-flight AcquireInTransactionAsync cancellation + FakeDbConnection generic branches
        var holderTxLock = await ((IDbTransaction)tx).TryAcquireInTransactionAsync("sqlite:tx-inflight", NullLogger.Instance);
        holderTxLock.IsSuccess.Should().BeTrue();
        await tx.CommitAsync();

        await using (var txConn2 = new SqliteConnection(_connStr))
        {
            await txConn2.OpenAsync();
            await using var tx2 = (SqliteTransaction)await txConn2.BeginTransactionAsync();
            using var txInflightCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(45));
            (await ((IDbTransaction)tx2).AcquireInTransactionAsync("sqlite:tx-inflight", NullLogger.Instance, txInflightCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            await tx2.RollbackAsync();
        }

        await holderTxLock.Value.DisposeAsync();

        // Drop __distributed_lock_sequence after DDL initialization so step 2 fails inside BEGIN IMMEDIATE and triggers TryRollbackSqliteAsync
        await using (var dropSeqConn = new SqliteConnection(_connStr))
        {
            await dropSeqConn.OpenAsync();
            await using var dropCmd = dropSeqConn.CreateCommand();
            dropCmd.CommandText = "DROP TABLE __distributed_lock_sequence;";
            await dropCmd.ExecuteNonQueryAsync();
        }

        var recoveredSeq = await sessionProvider.TryAcquireHandleAsync("sqlite:seq-fail-rollback");
        recoveredSeq.IsSuccess.Should().BeTrue();
        await recoveredSeq.Value.DisposeAsync();

        // Generic FakeDbConnection branches: 0 rows rollback, >100 sequence pruning, update throw rollback, and PollAcquireAsync error paths
        var fakeZeroConn = new FakeDbConnection();
        fakeZeroConn.ExecuteNonQueryAsyncHandler = (_, _) => Task.FromResult(0);
        using var fakeZeroProvider = new SqliteDistributedLockProvider(() => fakeZeroConn, NullLogger<SqliteDistributedLockProvider>.Instance);
        (await fakeZeroProvider.TryAcquireHandleAsync("sqlite:fake-zero")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);

        var fakePruneConn = new FakeDbConnection();
        fakePruneConn.ExecuteNonQueryAsyncHandler = (_, _) => Task.FromResult(1);
        fakePruneConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(150L);
        using var fakePruneProvider = new SqliteDistributedLockProvider(() => fakePruneConn, NullLogger<SqliteDistributedLockProvider>.Instance, new SqliteLockOptions { KeepaliveCadence = null });
        var prunedRes = await fakePruneProvider.TryAcquireHandleAsync("sqlite:fake-prune");
        prunedRes.IsSuccess.Should().BeTrue();
        prunedRes.Value.FencingToken.Should().Be(150L);
        await prunedRes.Value.DisposeAsync();

        var fakeFaultConn = new FakeDbConnection();
        var nonQueryStep = 0;
        fakeFaultConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            if (cmd.CommandText.Contains("UPDATE __distributed_locks SET fencing_token", StringComparison.Ordinal))
            {
                throw new InvalidOperationException("simulated update failure");
            }

            nonQueryStep++;
            return Task.FromResult(1);
        };
        fakeFaultConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(5L);
        using var fakeFaultProvider = new SqliteDistributedLockProvider(() => fakeFaultConn, NullLogger<SqliteDistributedLockProvider>.Instance);
        await fakeFaultProvider.Invoking(p => p.TryAcquireHandleAsync("sqlite:fake-fault", TimeSpan.FromMilliseconds(50))).Should().ThrowAsync<InvalidOperationException>();

        using var fakeAmbientFaultProvider = new SqliteDistributedLockProvider(fakeFaultConn, NullLogger<SqliteDistributedLockProvider>.Instance);
        await fakeAmbientFaultProvider.Invoking(p => p.TryAcquireHandleAsync("sqlite:fake-amb-fault")).Should().ThrowAsync<InvalidOperationException>();
        await fakeAmbientFaultProvider.Invoking(p => p.TryAcquireHandleAsync("sqlite:fake-amb-poll-fault", TimeSpan.FromMilliseconds(50))).Should().ThrowAsync<InvalidOperationException>();

        // 6. Renewal query exception + DisposeAsync DELETE exception + EnsureTableCreatedAsync SQLITE_BUSY fallback & transient busy retry
        var throwRenewalConn = new FakeDbConnection();
        throwRenewalConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("renewal and delete failure");
        var throwRenewalHandle = new SqliteDistributedLockHandle(
            throwRenewalConn,
            "sqlite:renew-throw",
            "o",
            NullLogger.Instance,
            TimeSpan.FromSeconds(5),
            TimeSpan.FromMilliseconds(20),
            10);
        var swRenew = System.Diagnostics.Stopwatch.StartNew();
        while (!throwRenewalHandle.HandleLostToken.IsCancellationRequested && swRenew.ElapsedMilliseconds < 1000)
        {
            await Task.Delay(15);
        }

        throwRenewalHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await throwRenewalHandle.DisposeAsync();

        var busyConn = new FakeDbConnection { ConnectionString = "Data Source=fake_busy_init.db" };
        var busyAttempt = 0;
        busyConn.ExecuteNonQueryAsyncHandler = (_, _) =>
        {
            if (++busyAttempt <= 2)
            {
                throw new SqliteException("database is locked", 5);
            }

            return Task.FromResult(1);
        };
        busyConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1L);
        using var busyProvider = new SqliteDistributedLockProvider(
            () => busyConn,
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions { KeepaliveCadence = null });
        var busyRes = await busyProvider.TryAcquireHandleAsync("sqlite:busy-recovered");
        busyRes.IsSuccess.Should().BeTrue();
        await busyRes.Value.DisposeAsync();

        // 7. Structured logging & OpenTelemetry metrics verification
        var recLogger = new RecordingLogger<SqliteDistributedLockProvider>();
        using var listener = new MeterListener();
        var longMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        var doubleMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        listener.InstrumentPublished = (inst, l) => { if (inst.Meter.Name == DistributedLockMetrics.MeterName) l.EnableMeasurementEvents(inst); };
        listener.SetMeasurementEventCallback<long>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; longMetrics.Add((inst.Name, d)); });
        listener.SetMeasurementEventCallback<double>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; doubleMetrics.Add((inst.Name, d)); });
        listener.Start();

        using var obsProvider = new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connStr),
            recLogger,
            new SqliteLockOptions { LockTtl = TimeSpan.FromSeconds(10), KeepaliveCadence = TimeSpan.FromSeconds(3), RetryInterval = TimeSpan.FromMilliseconds(10), MaxRetryInterval = TimeSpan.FromMilliseconds(20) });

        var sqOk = await obsProvider.TryAcquireHandleAsync("sqlite:obs-ok");
        sqOk.IsSuccess.Should().BeTrue();
        (await obsProvider.TryAcquireHandleAsync("sqlite:obs-ok")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
        (await obsProvider.TryAcquireHandleAsync("sqlite:obs-ok", TimeSpan.FromMilliseconds(25))).Error.Should().Be(DistributedLockErrors.Timeout);
        await sqOk.Value.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(500));

        recLogger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("sqlite:obs-ok"));
        recLogger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("sqlite:obs-ok"));
        longMetrics.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("provider") == "sqlite");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.wait_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "sqlite");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.hold_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "sqlite");
    }

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Enqueue((logLevel, formatter(state, exception)));
    }
}
