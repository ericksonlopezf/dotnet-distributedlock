// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.SqlServer;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace EricksonLopez.DistributedLock.SqlServer.Tests;

public sealed class SqlServerForensicRemediationTests
{
    [Fact]
    public void SqlServerLockOptions_Validate_RejectsInvalidSettings()
    {
        var badTimeout = new SqlServerLockOptions { CommandTimeoutSeconds = -1 };
        var badRetry = new SqlServerLockOptions { RetryInterval = TimeSpan.Zero };

        badTimeout.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*negative*");
        badRetry.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*greater than*");
        new SqlServerLockOptions { CommandTimeoutSeconds = 0, KeepaliveCadence = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().NotThrow();

        IServiceCollection nullSc = null!;
        Action actNull = () => nullSc.AddSqlServerDistributedLock(() => new FakeDbConnection());
        actNull.Should().Throw<ArgumentNullException>();
        new ServiceCollection().Invoking(s => s.AddSqlServerDistributedLock(() => new FakeDbConnection(), o => o.CommandTimeoutSeconds = -1)).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task TransactionConstructor_UsesTransactionLockOwner_AndRejectsCompletedTransaction()
    {
        var conn = new FakeDbConnection();
        FakeDbCommand? captured = null;
        conn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            captured = cmd;
            return Task.FromResult<object?>(0);
        };

        var tx = new FakeDbTransaction(conn);
        var provider = new SqlServerDistributedLockProvider(tx, NullLogger<SqlServerDistributedLockProvider>.Instance);

        var res = await provider.TryAcquireHandleAsync("sql:tx-ctor");
        res.IsSuccess.Should().BeTrue();
        captured.Should().NotBeNull();
        captured!.Parameters["@LockOwner"].Value.Should().Be("Transaction");
        await res.Value.DisposeAsync();
        await res.Value.DisposeAsync();

        // Once committed, transaction.Connection becomes null -> provider throws InvalidOperationException
        tx.Commit();
        var actAfterCommit = () => provider.TryAcquireHandleAsync("sql:tx-ctor-after-commit");
        await actAfterCommit.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task AmbientConnectionConstructor_UsesSessionOwner_AndExecutesExplicitReleaseOnDispose()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);

        var provider = new SqlServerDistributedLockProvider(conn, NullLogger<SqlServerDistributedLockProvider>.Instance);
        var res = await provider.TryAcquireHandleAsync("sql:ambient-session");
        res.IsSuccess.Should().BeTrue();

        await res.Value.DisposeAsync();
        await res.Value.DisposeAsync();

        conn.CommandsCreated.Should().Contain(c => c.CommandText.Contains("sys.sp_releaseapplock", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SqlServerDistributedLockHandle_DisposeAsyncWhenReturnCodeNegative_HandlesGracefully()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["@Result"].Value = -999;
            return Task.FromResult(0);
        };

        var handle = new SqlServerDistributedLockHandle(
            conn,
            "sql:neg-release",
            "sql:neg-release",
            "Session",
            NullLogger.Instance,
            keepaliveCadence: null,
            commandTimeoutSeconds: 15);

        await handle.DisposeAsync();
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SqlServerTransactionLockExtensions_WithOptionsNormalizeCase_UppercasesAndHashesConsistently()
    {
        var conn = new FakeDbConnection();
        FakeDbCommand? captured = null;
        conn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            captured = cmd;
            return Task.FromResult<object?>(0);
        };

        var tx = new FakeDbTransaction(conn);
        var opts = new SqlServerLockOptions { NormalizeCase = true, CommandTimeoutSeconds = 40 };

        var res = await ((IDbTransaction)tx).TryAcquireInTransactionAsync("Orders:MixedCase:Key", NullLogger.Instance, opts);
        res.IsSuccess.Should().BeTrue();
        captured!.Parameters["@Resource"].Value.Should().Be("ORDERS:MIXEDCASE:KEY");
        await res.Value.DisposeAsync();

        var acq = await ((IDbTransaction)tx).AcquireInTransactionAsync("Orders:MixedCase:Block", NullLogger.Instance, opts);
        acq.IsSuccess.Should().BeTrue();
        await acq.Value.DisposeAsync();
    }

    [Fact]
    public async Task AcquireAsync_WithBoundedAndZeroTimeout_RoutesThroughConcreteProvider()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-1);

        var provider = new SqlServerDistributedLockProvider(() => conn, NullLogger<SqlServerDistributedLockProvider>.Instance);
        var zero = await provider.AcquireAsync("sql:zero-acq", TimeSpan.Zero);
        zero.IsFailure.Should().BeTrue();
        zero.Error.Should().Be(DistributedLockErrors.Timeout);

        var huge = await provider.AcquireHandleAsync("sql:max-acq", TimeSpan.MaxValue);
        huge.IsFailure.Should().BeTrue();
        huge.Error.Should().Be(DistributedLockErrors.Timeout);
    }

    [Fact]
    public async Task AmbientSyncConnection_HandleKeepaliveAndDbTransactionExtensions_CoverAllLifecycleBranches()
    {
        // 1. Pure synchronous IDbConnection ambient session lock + sync sp_releaseapplock + throwing release + closed release
        var syncConn = new FakeSyncConnection { State = ConnectionState.Open, ExecuteScalarHandler = _ => 0, ExecuteNonQueryHandler = _ => 0 };
        var syncProvider = new SqlServerDistributedLockProvider(syncConn, NullLogger<SqlServerDistributedLockProvider>.Instance);
        var syncLock = await syncProvider.TryAcquireHandleAsync("sql:sync-ambient");
        syncLock.IsSuccess.Should().BeTrue();
        await syncLock.Value.DisposeAsync();
        await syncLock.Value.DisposeAsync();

        var throwingAmbientConn = new FakeDbConnection();
        throwingAmbientConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);
        throwingAmbientConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("release boom");
        var throwingAmbientProvider = new SqlServerDistributedLockProvider(throwingAmbientConn, NullLogger<SqlServerDistributedLockProvider>.Instance);
        var throwingAmbientLock = await throwingAmbientProvider.TryAcquireHandleAsync("sql:throw-ambient");
        await throwingAmbientLock.Value.DisposeAsync();

        // 2. Session handle: keepalive on closed connection -> HandleLostToken + throwing release in DisposeAsync
        var closedKeepaliveConn = new FakeDbConnection();
        closedKeepaliveConn.Close();
        var kaHandle = new SqlServerDistributedLockHandle(
            closedKeepaliveConn,
            "sql:ka-closed",
            "sql:ka-closed",
            "Session",
            NullLogger.Instance,
            keepaliveCadence: TimeSpan.FromMilliseconds(25),
            commandTimeoutSeconds: 10);

        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!kaHandle.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 1000)
        {
            await Task.Delay(15);
        }

        kaHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await kaHandle.DisposeAsync();
        await kaHandle.DisposeAsync();

        var throwReleaseConn = new FakeDbConnection();
        throwReleaseConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("sp_releaseapplock failed");
        var throwHandle = new SqlServerDistributedLockHandle(
            throwReleaseConn,
            "sql:throw-rel",
            "sql:throw-rel",
            "Session",
            NullLogger.Instance,
            keepaliveCadence: null,
            commandTimeoutSeconds: 10);
        await throwHandle.DisposeAsync();

        // 3. Concrete AcquireAsync success + InfiniteTimeSpan + DbTransaction extension overloads + pre-cancellation
        var okConn = new FakeDbConnection();
        okConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);
        okConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["@Result"].Value = 0;
            return Task.FromResult(0);
        };
        var okProvider = new SqlServerDistributedLockProvider(() => okConn, NullLogger<SqlServerDistributedLockProvider>.Instance, new SqlServerLockOptions { KeepaliveCadence = null });
        var okAcq = await okProvider.AcquireAsync("sql:ok-acq", TimeSpan.FromSeconds(2));
        okAcq.IsSuccess.Should().BeTrue();
        await okAcq.Value.DisposeAsync();

        var infAcq = await okProvider.AcquireHandleAsync("sql:inf-acq", Timeout.InfiniteTimeSpan);
        infAcq.IsSuccess.Should().BeTrue();
        await infAcq.Value.DisposeAsync();

        var dbTx = new FakeDbTransaction(okConn);
        var opts = new SqlServerLockOptions { NormalizeCase = true };
        var dbTry = await dbTx.TryAcquireInTransactionAsync("sql:dbtx-try", NullLogger.Instance, opts);
        dbTry.IsSuccess.Should().BeTrue();
        await dbTry.Value.DisposeAsync();

        var dbAcq = await dbTx.AcquireInTransactionAsync("sql:dbtx-acq", NullLogger.Instance, opts);
        dbAcq.IsSuccess.Should().BeTrue();
        await dbAcq.Value.DisposeAsync();

        using var preCts = new CancellationTokenSource();
        await preCts.CancelAsync();
        var preTry = await dbTx.TryAcquireInTransactionAsync("sql:dbtx-cancel", NullLogger.Instance, opts, preCts.Token);
        preTry.Error.Should().Be(DistributedLockErrors.Canceled);

        // 4. Structured logging & OpenTelemetry metrics verification
        var recLogger = new RecordingLogger<SqlServerDistributedLockProvider>();
        using var listener = new MeterListener();
        var longMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        var doubleMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        listener.InstrumentPublished = (inst, l) => { if (inst.Meter.Name == DistributedLockMetrics.MeterName) l.EnableMeasurementEvents(inst); };
        listener.SetMeasurementEventCallback<long>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; longMetrics.Add((inst.Name, d)); });
        listener.SetMeasurementEventCallback<double>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; doubleMetrics.Add((inst.Name, d)); });
        listener.Start();

        var obsCode = 0;
        var obsProvider = new SqlServerDistributedLockProvider(
            () =>
            {
                var c = new FakeDbConnection();
                c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(obsCode);
                c.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["@Result"].Value = 0; return Task.FromResult(0); };
                return c;
            },
            recLogger,
            new SqlServerLockOptions { KeepaliveCadence = TimeSpan.FromSeconds(5) });

        var sqlOk = await obsProvider.TryAcquireHandleAsync("sql:obs-ok");
        sqlOk.IsSuccess.Should().BeTrue();
        await sqlOk.Value.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(500));

        obsCode = -1;
        (await obsProvider.TryAcquireHandleAsync("sql:obs-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
        (await obsProvider.TryAcquireHandleAsync("sql:obs-to", TimeSpan.FromMilliseconds(20))).Error.Should().Be(DistributedLockErrors.Timeout);

        recLogger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("sql:obs-ok"));
        longMetrics.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("provider") == "sqlserver");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.wait_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "sqlserver");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.hold_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "sqlserver");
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
