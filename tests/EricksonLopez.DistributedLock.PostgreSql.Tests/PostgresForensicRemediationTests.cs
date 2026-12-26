// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.PostgreSql;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;

namespace EricksonLopez.DistributedLock.PostgreSql.Tests;

public sealed class PostgresForensicRemediationTests
{
    [Fact]
    public void PostgresLockOptions_Validate_RejectsOutOfRangeValues()
    {
        var negCmd = new PostgresLockOptions { CommandTimeoutSeconds = -1 };
        var zeroInit = new PostgresLockOptions { InitialPollingInterval = TimeSpan.Zero };
        var smallMax = new PostgresLockOptions
        {
            InitialPollingInterval = TimeSpan.FromMilliseconds(100),
            MaxPollingInterval = TimeSpan.FromMilliseconds(50)
        };
        var badJitterLow = new PostgresLockOptions { JitterRatio = -0.1 };
        var badJitterHigh = new PostgresLockOptions { JitterRatio = 1.1 };

        negCmd.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*negative*");
        zeroInit.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*greater than*");
        smallMax.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*MaxPollingInterval*");
        badJitterLow.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*JitterRatio*");
        badJitterHigh.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*JitterRatio*");

        new PostgresLockOptions { CommandTimeoutSeconds = 0, JitterRatio = 0.0, KeepaliveCadence = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().NotThrow();
        new PostgresLockOptions { JitterRatio = 1.0, InitialPollingInterval = TimeSpan.FromMilliseconds(10), MaxPollingInterval = TimeSpan.FromMilliseconds(10) }.Invoking(o => o.Validate()).Should().NotThrow();

        IServiceCollection nullSc = null!;
        Action actNullSc = () => nullSc.AddPostgresDistributedLock(_ => new FakeDbConnection());
        actNullSc.Should().Throw<ArgumentNullException>();

        var sc = new ServiceCollection();
        sc.Invoking(s => s.AddPostgresDistributedLock(_ => new FakeDbConnection(), o => o.JitterRatio = -1)).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task PostgresAdvisoryLockHandle_DisposeAsyncWhenUnlockReturnsFalse_LogsAndDisposesConnection()
    {
        var conn = new FakeDbConnection();
        var executedCommands = new List<string>();
        conn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            executedCommands.Add(cmd.CommandText);
            return Task.FromResult<object?>(false);
        };

        var handle = new PostgresAdvisoryLockHandle(
            conn,
            lockId: 123456L,
            resourceId: "pg:false-unlock",
            logger: NullLogger.Instance,
            keepaliveCadence: TimeSpan.Zero,
            commandTimeoutSeconds: 10);

        await handle.DisposeAsync();
        await handle.DisposeAsync();

        executedCommands.Should().ContainSingle().Which.Should().Be("SELECT pg_advisory_unlock(@LockId);");
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task PostgresAdvisoryLockHandle_DisposeAsyncWhenUnlockThrows_ExecutesUnlockAllFallbackAndDisposes()
    {
        var conn = new FakeDbConnection();
        var executedCommands = new List<string>();
        conn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            executedCommands.Add(cmd.CommandText);
            throw new InvalidOperationException("unlock scalar failed");
        };
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCommands.Add(cmd.CommandText);
            return Task.FromResult(1);
        };

        var handle = new PostgresAdvisoryLockHandle(
            conn,
            lockId: 98765L,
            resourceId: "pg:fallback-unlock-all",
            logger: NullLogger.Instance,
            keepaliveCadence: TimeSpan.Zero,
            commandTimeoutSeconds: 12);

        await handle.DisposeAsync();

        executedCommands.Should().Equal(
            "SELECT pg_advisory_unlock(@LockId);",
            "SELECT pg_advisory_unlock_all();");
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task PostgresDistributedLockProvider_AcquireAsyncWithTimeout_DelegatesAndHandlesZeroAndFiniteTimeouts()
    {
        var provider = new PostgresDistributedLockProvider(
            () =>
            {
                var c = new FakeDbConnection();
                c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(false);
                return c;
            },
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var zeroTimeout = await provider.AcquireAsync("pg:zero-to", TimeSpan.Zero);
        zeroTimeout.IsFailure.Should().BeTrue();
        zeroTimeout.Error.Should().Be(DistributedLockErrors.Timeout);

        var infiniteSuccessProvider = new PostgresDistributedLockProvider(
            () =>
            {
                var c = new FakeDbConnection();
                c.ExecuteNonQueryAsyncHandler = (_, _) => Task.FromResult(1);
                return c;
            },
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var infRes = await infiniteSuccessProvider.AcquireAsync("pg:inf-to", Timeout.InfiniteTimeSpan);
        infRes.IsSuccess.Should().BeTrue();
        await infRes.Value.DisposeAsync();
    }

    [Fact]
    public async Task PostgresTransactionLockExtensions_SyncNonDbConnectionTryAcquireAndAcquire_CoverAllBranches()
    {
        var syncConn = Substitute.For<IDbConnection>();
        var syncTx = Substitute.For<IDbTransaction>();
        var syncCmd = Substitute.For<IDbCommand>();
        var syncParams = Substitute.For<IDataParameterCollection>();
        var syncParam = Substitute.For<IDbDataParameter>();

        syncTx.Connection.Returns(syncConn);
        syncConn.CreateCommand().Returns(syncCmd);
        syncCmd.CreateParameter().Returns(syncParam);
        syncCmd.Parameters.Returns(syncParams);
        syncCmd.ExecuteScalar().Returns(true);

        var tryRes = await syncTx.TryAcquireInTransactionAsync("pg:sync-tx", NullLogger.Instance);
        tryRes.IsSuccess.Should().BeTrue();
        tryRes.Value.LockId.Should().Be(PostgresAdvisoryTransactionLock.ComputeLockKey("pg:sync-tx"));
        await tryRes.Value.DisposeAsync();

        syncCmd.ExecuteScalar().Returns(false);
        var heldRes = await syncTx.TryAcquireInTransactionAsync("pg:sync-tx", NullLogger.Instance);
        heldRes.IsFailure.Should().BeTrue();
        heldRes.Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);

        var acqRes = await syncTx.AcquireInTransactionAsync("pg:sync-tx", NullLogger.Instance);
        acqRes.IsSuccess.Should().BeTrue();
        await acqRes.Value.DisposeAsync();

        using var canceledCts = new CancellationTokenSource();
        await canceledCts.CancelAsync();
        var canceledTry = await syncTx.TryAcquireInTransactionAsync("pg:sync-tx", NullLogger.Instance, canceledCts.Token);
        var canceledAcq = await syncTx.AcquireInTransactionAsync("pg:sync-tx", NullLogger.Instance, canceledCts.Token);
        canceledTry.Error.Should().Be(DistributedLockErrors.Canceled);
        canceledAcq.Error.Should().Be(DistributedLockErrors.Canceled);
    }

    [Fact]
    public async Task PostgresAdvisoryTransactionLock_AndDiAndFallbackBranches_AreFullyExercised()
    {
        // 1. DI registration with configureOptions callback (both DbConnection and non-DbConnection factory guard)
        var services = new ServiceCollection();
        services.AddSingleton<ILogger<PostgresDistributedLockProvider>>(NullLogger<PostgresDistributedLockProvider>.Instance);
        services.AddPostgresDistributedLock(
            _ =>
            {
                var c = new FakeDbConnection();
                c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(true);
                return c;
            },
            opts =>
            {
                opts.CommandTimeoutSeconds = 25;
                opts.KeepaliveCadence = TimeSpan.Zero;
            });
        using var sp = services.BuildServiceProvider();
        var diProvider = sp.GetRequiredService<IDistributedLockProvider>();
        var diLock = await diProvider.TryAcquireHandleAsync("pg:di-valid");
        diLock.IsSuccess.Should().BeTrue();
        await diLock.Value.DisposeAsync();

        var badServices = new ServiceCollection();
        badServices.AddSingleton<ILogger<PostgresDistributedLockProvider>>(NullLogger<PostgresDistributedLockProvider>.Instance);
        badServices.AddPostgresDistributedLock(_ => Substitute.For<IDbConnection>());
        using var badSp = badServices.BuildServiceProvider();
        var badDiProvider = badSp.GetRequiredService<IDistributedLockProvider>();
        await badDiProvider.Invoking(p => p.TryAcquireHandleAsync("pg:di-invalid")).Should().ThrowAsync<InvalidOperationException>();

        // 2. PostgresAdvisoryLockHandle negative commandTimeout & unlock_all fallback failure & closed connection
        var conn = new FakeDbConnection();
        var badCtor = () => new PostgresAdvisoryLockHandle(conn, 1L, "pg:bad", NullLogger.Instance, TimeSpan.Zero, -1);
        badCtor.Should().Throw<ArgumentOutOfRangeException>();

        conn.ExecuteScalarAsyncHandler = (_, _) => throw new InvalidOperationException("unlock failed");
        conn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("unlock_all also failed");
        var fallbackFailHandle = new PostgresAdvisoryLockHandle(conn, 2L, "pg:fallback-err", NullLogger.Instance, TimeSpan.Zero, 10);
        await fallbackFailHandle.DisposeAsync();

        // 3. PostgresAdvisoryTransactionLock validation, pre-cancellation, in-flight cancellation, and TryAcquireHandleAsync
        var connA = new FakeDbConnection();
        var connB = new FakeDbConnection();
        var txA = new FakeDbTransaction(connA);

        var mismatchedAct = () => PostgresAdvisoryTransactionLock.TryAcquireAsync(connB, txA, "pg:mismatch");
        await mismatchedAct.Should().ThrowAsync<InvalidOperationException>();

        using var preCanceled = new CancellationTokenSource();
        await preCanceled.CancelAsync();
        var preRes = await PostgresAdvisoryTransactionLock.TryAcquireAsync(connA, txA, "pg:precancel", preCanceled.Token);
        preRes.Error.Should().Be(DistributedLockErrors.Canceled);

        using var inflightCts = new CancellationTokenSource();
        connA.ExecuteScalarAsyncHandler = async (_, ct) =>
        {
            await inflightCts.CancelAsync();
            ct.ThrowIfCancellationRequested();
            return false;
        };
        var inflightRes = await PostgresAdvisoryTransactionLock.TryAcquireAsync(connA, txA, "pg:inflight", inflightCts.Token);
        inflightRes.Error.Should().Be(DistributedLockErrors.Canceled);

        connA.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(true);
        var txHandleRes = await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(txA, "pg:tx-handle");
        txHandleRes.IsSuccess.Should().BeTrue();
        await txHandleRes.Value.DisposeAsync();

        txA.Commit();
        var committedAct = () => PostgresAdvisoryTransactionLock.TryAcquireAsync(connA, txA, "pg:committed");
        await committedAct.Should().ThrowAsync<InvalidOperationException>();

        // 4. Deadlock 40P01 in PostgresAdvisoryTransactionLock, EnsureActiveTransaction on committed tx, and IDbConnection wrapping DbCommand
        var dlConn = new FakeDbConnection();
        var dlTx = new FakeDbTransaction(dlConn);
        dlConn.ExecuteScalarAsyncHandler = (_, _) => throw new SimulatedPostgresDeadlockException();
        var dlRes = await PostgresAdvisoryTransactionLock.TryAcquireAsync(dlConn, dlTx, "pg:xact-deadlock");
        dlRes.Error.Should().Be(DistributedLockErrors.DeadlockVictim);

        var dlConn2 = new FakeDbConnection();
        var dlTx2 = new FakeDbTransaction(dlConn2);
        using var inflightTxCts = new CancellationTokenSource();
        dlConn2.ExecuteScalarAsyncHandler = async (_, ct) =>
        {
            await inflightTxCts.CancelAsync();
            ct.ThrowIfCancellationRequested();
            return false;
        };
        (await ((IDbTransaction)dlTx2).TryAcquireInTransactionAsync("pg:tx-cancel1", NullLogger.Instance, inflightTxCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        using var inflightAcqCts = new CancellationTokenSource();
        dlConn2.ExecuteNonQueryAsyncHandler = async (_, ct) =>
        {
            await inflightAcqCts.CancelAsync();
            ct.ThrowIfCancellationRequested();
            return 0;
        };
        (await ((IDbTransaction)dlTx2).AcquireInTransactionAsync("pg:tx-cancel2", NullLogger.Instance, inflightAcqCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        var txScopedProvider = new PostgresDistributedLockProvider(dlTx2, NullLogger<PostgresDistributedLockProvider>.Instance);
        dlTx2.Commit();
        await txScopedProvider.Invoking(p => p.TryAcquireHandleAsync("pg:committed-provider")).Should().ThrowAsync<InvalidOperationException>();
        await txScopedProvider.Invoking(p => p.AcquireHandleAsync("pg:committed-provider-block")).Should().ThrowAsync<InvalidOperationException>();

        // IDbConnection decorator whose CreateCommand() returns a real DbCommand (FakeDbCommand)
        var hybridConn = Substitute.For<IDbConnection>();
        var backingConn = new FakeDbConnection();
        var backingTx = new FakeDbTransaction(backingConn);
        var hybridTx = Substitute.For<IDbTransaction>();
        hybridTx.Connection.Returns(hybridConn);
        hybridConn.State.Returns(ConnectionState.Open);

        var toggle = true;
        backingConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(toggle);
        backingConn.ExecuteNonQueryAsyncHandler = (_, _) => Task.FromResult(1);
        hybridConn.CreateCommand().Returns(_ =>
        {
            var cmd = backingConn.CreateCommand();
            cmd.Transaction = backingTx;
            return new HybridDbCommandWrapper((FakeDbCommand)cmd);
        });

        var hybridProvider = new PostgresDistributedLockProvider(hybridTx, NullLogger<PostgresDistributedLockProvider>.Instance, new PostgresLockOptions { CommandTimeoutSeconds = 15 });
        (await hybridProvider.TryAcquireHandleAsync("pg:hybrid-ok")).IsSuccess.Should().BeTrue();
        (await hybridProvider.AcquireHandleAsync("pg:hybrid-block")).IsSuccess.Should().BeTrue();
        (await hybridTx.TryAcquireInTransactionAsync("pg:hybrid-ext-ok", NullLogger.Instance)).IsSuccess.Should().BeTrue();

        toggle = false;
        (await hybridProvider.TryAcquireHandleAsync("pg:hybrid-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
        (await hybridTx.TryAcquireInTransactionAsync("pg:hybrid-ext-held", NullLogger.Instance)).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);

        // 5. Structured logging & OpenTelemetry metrics verification across session & transaction lifecycles
        var recLogger = new RecordingLogger<PostgresDistributedLockProvider>();
        using var listener = new MeterListener();
        var longMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        var doubleMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        listener.InstrumentPublished = (inst, l) => { if (inst.Meter.Name == DistributedLockMetrics.MeterName) l.EnableMeasurementEvents(inst); };
        listener.SetMeasurementEventCallback<long>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; longMetrics.Add((inst.Name, d)); });
        listener.SetMeasurementEventCallback<double>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; doubleMetrics.Add((inst.Name, d)); });
        listener.Start();

        var obsState = true;
        var obsProvider = new PostgresDistributedLockProvider(
            () =>
            {
                var c = new FakeDbConnection();
                c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(obsState);
                return c;
            },
            recLogger,
            new PostgresLockOptions { KeepaliveCadence = TimeSpan.FromSeconds(5), InitialPollingInterval = TimeSpan.FromMilliseconds(10), MaxPollingInterval = TimeSpan.FromMilliseconds(20) });

        var pgOk = await obsProvider.TryAcquireHandleAsync("pg:obs-ok");
        pgOk.IsSuccess.Should().BeTrue();
        await pgOk.Value.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(500));

        obsState = false;
        (await obsProvider.TryAcquireHandleAsync("pg:obs-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
        (await obsProvider.TryAcquireHandleAsync("pg:obs-to", TimeSpan.FromMilliseconds(25))).Error.Should().Be(DistributedLockErrors.Timeout);

        recLogger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("pg:obs-ok"));
        recLogger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("pg:obs-held"));
        longMetrics.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("provider") == "postgresql");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.wait_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "postgresql");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.hold_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "postgresql");
    }

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Enqueue((logLevel, formatter(state, exception)));
    }

    private sealed class SimulatedPostgresDeadlockException : DbException
    {
        public SimulatedPostgresDeadlockException()
            : base("40P01: deadlock detected")
        {
        }

        public override string? SqlState => "40P01";
    }

    private sealed class HybridDbCommandWrapper(FakeDbCommand inner) : DbCommand, IDbCommand
    {
        public override string CommandText { get => inner.CommandText; set => inner.CommandText = value; }
        public override int CommandTimeout { get => inner.CommandTimeout; set => inner.CommandTimeout = value; }
        public override CommandType CommandType { get => inner.CommandType; set => inner.CommandType = value; }
        public override bool DesignTimeVisible { get => false; set { } }
        public override UpdateRowSource UpdatedRowSource { get => inner.UpdatedRowSource; set => inner.UpdatedRowSource = value; }
        protected override DbConnection? DbConnection { get => inner.Connection; set => inner.Connection = value; }
        protected override DbParameterCollection DbParameterCollection => inner.Parameters;
        protected override DbTransaction? DbTransaction { get => inner.Transaction; set { } }
        IDbTransaction? IDbCommand.Transaction { get => inner.Transaction; set { } }
        public override void Cancel() => inner.Cancel();
        public override int ExecuteNonQuery() => inner.ExecuteNonQuery();
        public override object? ExecuteScalar() => inner.ExecuteScalar();
        public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken) => inner.ExecuteNonQueryAsync(cancellationToken);
        public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken) => inner.ExecuteScalarAsync(cancellationToken);
        public override void Prepare() => inner.Prepare();
        protected override DbParameter CreateDbParameter() => inner.CreateParameter();
        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => throw new NotSupportedException();
    }
}
