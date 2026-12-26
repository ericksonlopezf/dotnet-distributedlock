// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.MariaDb;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using Xunit;

namespace EricksonLopez.DistributedLock.MariaDb.Tests;

public sealed class MariaDbForensicRemediationTests
{
    [Fact]
    public void MariaDbLockOptions_Validate_RejectsInvalidSettings()
    {
        new MariaDbLockOptions { CommandTimeoutSeconds = -1 }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*negative*");
        new MariaDbLockOptions { MaxAcquisitionTimeoutSeconds = 0 }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*greater than*");
        new MariaDbLockOptions { RetryInterval = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*greater than*");
        new MariaDbLockOptions { CommandTimeoutSeconds = 0, MaxAcquisitionTimeoutSeconds = 1, KeepaliveCadence = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().NotThrow();

        IServiceCollection nullSc = null!;
        Action actNull = () => nullSc.AddMariaDbDistributedLock(() => new FakeDbConnection());
        actNull.Should().Throw<ArgumentNullException>();
        new ServiceCollection().Invoking(s => s.AddMariaDbDistributedLock(() => new FakeDbConnection(), o => o.CommandTimeoutSeconds = -1)).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task SharedAmbientConnection_RejectsSecondConcurrentLockOnSameSession_AndAllowsReacquireAfterDispose()
    {
        // Regression test for P0 ELDL-005: MariaDB GET_LOCK implicitly releases prior lock on the same connection!
        var sharedConn = new FakeDbConnection();
        sharedConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1);

        var provider = new MariaDbDistributedLockProvider(sharedConn, NullLogger<MariaDbDistributedLockProvider>.Instance);

        var first = await provider.TryAcquireHandleAsync("mariadb:first");
        first.IsSuccess.Should().BeTrue();

        // Attempting a second lock on the SAME MariaDB connection while first is active MUST throw InvalidOperationException!
        var actSecond = () => provider.TryAcquireHandleAsync("mariadb:second");
        await actSecond.Should().ThrowAsync<InvalidOperationException>()
            .WithMessage("*at most one active GET_LOCK user lock per physical session*");

        // Same guard applies to AcquireAllAsync on a shared ambient MariaDB connection
        var actBatch = () => provider.AcquireAllAsync(["mariadb:b1", "mariadb:b2"]);
        await actBatch.Should().ThrowAsync<InvalidOperationException>();

        // Once first handle is disposed, the session slot is released and a new lock can be acquired
        await first.Value.DisposeAsync();

        var afterRelease = await provider.TryAcquireHandleAsync("mariadb:second");
        afterRelease.IsSuccess.Should().BeTrue();
        await afterRelease.Value.DisposeAsync();
    }

    [Fact]
    public async Task PostCommitTransactionLockHandle_DisposeAsync_DetachesCompletedTransactionAndReleasesSlot()
    {
        // Regression test for P0 ELDL-003 & ELDL-005 in MariaDB transaction extensions
        var conn = new FakeDbConnection();
        FakeDbCommand? releaseCmd = null;
        conn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            if (cmd.CommandText.Contains("RELEASE_LOCK", StringComparison.Ordinal))
            {
                releaseCmd = cmd;
            }

            return Task.FromResult<object?>(1);
        };

        var tx = new FakeDbTransaction(conn);
        var opts = new MariaDbLockOptions { DatabaseScope = "tenant:maria" };

        var first = await ((IDbTransaction)tx).TryAcquireInTransactionAsync("order:99", NullLogger.Instance, opts);
        first.IsSuccess.Should().BeTrue();

        // Second concurrent transaction lock on same connection is blocked by MariaDB single-lock-per-session guard
        var actSecond = () => ((IDbTransaction)tx).TryAcquireInTransactionAsync("order:100", NullLogger.Instance, opts);
        await actSecond.Should().ThrowAsync<InvalidOperationException>();

        // Commit transaction -> tx.Connection becomes null
        tx.Commit();

        // Post-commit disposal detaches dead transaction, releases user lock, and frees session slot
        await first.Value.DisposeAsync();
        releaseCmd.Should().NotBeNull();
        releaseCmd!.Transaction.Should().BeNull();
        releaseCmd.Parameters["@Resource"].Value.Should().Be(@"tenant\:maria:order:99");

        var tx2 = new FakeDbTransaction(conn);
        var next = await ((IDbTransaction)tx2).AcquireInTransactionAsync("order:100", NullLogger.Instance, opts);
        next.IsSuccess.Should().BeTrue();
        await next.Value.DisposeAsync();
    }

    [Fact]
    public async Task ScopeEscaping_AndCaseFoldedLongKeyHashing_PreventCollisions()
    {
        var conn1 = new FakeDbConnection();
        var conn2 = new FakeDbConnection();
        string? res1 = null;
        string? res2 = null;
        conn1.ExecuteScalarAsyncHandler = (cmd, _) => { res1 = (string?)cmd.Parameters["@Resource"].Value; return Task.FromResult<object?>(1); };
        conn2.ExecuteScalarAsyncHandler = (cmd, _) => { res2 = (string?)cmd.Parameters["@Resource"].Value; return Task.FromResult<object?>(1); };

        var p1 = new MariaDbDistributedLockProvider(() => conn1, NullLogger<MariaDbDistributedLockProvider>.Instance, new MariaDbLockOptions { DatabaseScope = "a:b" });
        var p2 = new MariaDbDistributedLockProvider(() => conn2, NullLogger<MariaDbDistributedLockProvider>.Instance, new MariaDbLockOptions { DatabaseScope = "a" });

        var h1 = await p1.TryAcquireHandleAsync("c");
        var h2 = await p2.TryAcquireHandleAsync("b:c");
        res1.Should().NotBe(res2);
        await h1.Value.DisposeAsync();
        await h2.Value.DisposeAsync();

        var longUpper = "MARIADB:TENANT:" + new string('Z', 70);
        var longLower = longUpper.ToLowerInvariant();

        var hUpper = await p1.TryAcquireHandleAsync(longUpper);
        var hashUpper = res1;
        await hUpper.Value.DisposeAsync();

        var hLower = await p1.TryAcquireHandleAsync(longLower);
        var hashLower = res1;
        await hLower.Value.DisposeAsync();

        hashUpper.Should().Be(hashLower);
    }

    [Fact]
    public async Task DedicatedSessionFactory_SupportsAcquireAllAsync_AcrossSeparateConnections()
    {
        var provider = new MariaDbDistributedLockProvider(
            () =>
            {
                var c = new FakeDbConnection();
                c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1);
                return c;
            },
            NullLogger<MariaDbDistributedLockProvider>.Instance,
            new MariaDbLockOptions { KeepaliveCadence = null });

        var batch = await provider.AcquireAllAsync(["maria:k2", "maria:k1"], TimeSpan.FromSeconds(2));
        batch.IsSuccess.Should().BeTrue();
        await batch.Value.DisposeAsync();
    }

    [Fact]
    public async Task DeadlockError1213_SyncAmbientHandleKeepaliveAndDbTransactionOverloads_CoverAllBranches()
    {
        var deadlockEx = CreateMySqlException(1213);

        var dlSessionProvider = new MariaDbDistributedLockProvider(
            () =>
            {
                var c = new FakeDbConnection();
                c.ExecuteScalarAsyncHandler = (_, _) => throw deadlockEx;
                return c;
            },
            NullLogger<MariaDbDistributedLockProvider>.Instance);

        (await dlSessionProvider.TryAcquireHandleAsync("maria:dl1")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlSessionProvider.TryAcquireHandleAsync("maria:dl2", TimeSpan.FromSeconds(1))).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlSessionProvider.AcquireAsync("maria:dl3", TimeSpan.FromSeconds(1))).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlSessionProvider.AcquireHandleAsync("maria:dl4")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);

        var dlAmbientConn = new FakeDbConnection();
        dlAmbientConn.ExecuteScalarAsyncHandler = (_, _) => throw deadlockEx;
        var dlAmbientProvider = new MariaDbDistributedLockProvider(dlAmbientConn, NullLogger<MariaDbDistributedLockProvider>.Instance);
        (await dlAmbientProvider.TryAcquireHandleAsync("maria:dla1")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlAmbientProvider.TryAcquireHandleAsync("maria:dla2", TimeSpan.FromSeconds(1))).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlAmbientProvider.AcquireHandleAsync("maria:dla3")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);

        var dlTx = new FakeDbTransaction(dlAmbientConn);
        var opts = new MariaDbLockOptions { DatabaseScope = "s" };
        (await dlTx.TryAcquireInTransactionAsync("maria:dltx1", NullLogger.Instance, opts)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlTx.AcquireInTransactionAsync("maria:dltx2", NullLogger.Instance, opts)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);

        using var preCanceled = new CancellationTokenSource();
        await preCanceled.CancelAsync();
        (await dlTx.TryAcquireInTransactionAsync("maria:pre1", NullLogger.Instance, opts, preCanceled.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
        (await dlTx.AcquireInTransactionAsync("maria:pre2", NullLogger.Instance, opts, preCanceled.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        // Concrete AcquireAsync(timeout) success + Sync ambient handle DisposeAsync (0 return, throw, double dispose) + session handle 0/throw/closed keepalive
        var okConn = new FakeDbConnection();
        okConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1);
        var okProvider = new MariaDbDistributedLockProvider(() => okConn, NullLogger<MariaDbDistributedLockProvider>.Instance, new MariaDbLockOptions { KeepaliveCadence = null });
        var okAcq = await okProvider.AcquireAsync("maria:acq-ok", TimeSpan.FromSeconds(2));
        okAcq.IsSuccess.Should().BeTrue();
        await okAcq.Value.DisposeAsync();

        var syncConn = new FakeSyncConnection { State = ConnectionState.Open, ExecuteScalarHandler = _ => 1 };
        var syncProvider = new MariaDbDistributedLockProvider(syncConn, NullLogger<MariaDbDistributedLockProvider>.Instance);
        var syncHandle = await syncProvider.TryAcquireHandleAsync("maria:sync-amb");
        syncHandle.IsSuccess.Should().BeTrue();
        syncConn.ExecuteScalarHandler = _ => 0;
        await syncHandle.Value.DisposeAsync();
        await syncHandle.Value.DisposeAsync();

        var throwAmbConn = new FakeDbConnection();
        var callIdx = 0;
        throwAmbConn.ExecuteScalarAsyncHandler = (_, _) =>
            ++callIdx == 1 ? Task.FromResult<object?>(1) : throw new InvalidOperationException("release error");
        var throwAmbProvider = new MariaDbDistributedLockProvider(throwAmbConn, NullLogger<MariaDbDistributedLockProvider>.Instance);
        var throwAmbHandle = await throwAmbProvider.TryAcquireHandleAsync("maria:throw-amb");
        await throwAmbHandle.Value.DisposeAsync();

        var zeroHandleConn = new FakeDbConnection();
        zeroHandleConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);
        var zeroHandle = new MariaDbDistributedLockHandle(zeroHandleConn, "maria:z", "maria:z", NullLogger.Instance, null, 10);
        await zeroHandle.DisposeAsync();

        var closedKaConn = new FakeDbConnection();
        closedKaConn.Close();
        var kaHandle = new MariaDbDistributedLockHandle(closedKaConn, "maria:ka", "maria:ka", NullLogger.Instance, TimeSpan.FromMilliseconds(25), 10);
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!kaHandle.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 1000)
        {
            await Task.Delay(15);
        }

        kaHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await kaHandle.DisposeAsync();

        // Structured logging & OpenTelemetry metrics verification
        var recLogger = new RecordingLogger<MariaDbDistributedLockProvider>();
        using var listener = new MeterListener();
        var longMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        var doubleMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        listener.InstrumentPublished = (inst, l) => { if (inst.Meter.Name == DistributedLockMetrics.MeterName) l.EnableMeasurementEvents(inst); };
        listener.SetMeasurementEventCallback<long>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; longMetrics.Add((inst.Name, d)); });
        listener.SetMeasurementEventCallback<double>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; doubleMetrics.Add((inst.Name, d)); });
        listener.Start();

        var obsRet = 1;
        var obsProvider = new MariaDbDistributedLockProvider(
            () =>
            {
                var c = new FakeDbConnection();
                c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(obsRet);
                return c;
            },
            recLogger,
            new MariaDbLockOptions { KeepaliveCadence = TimeSpan.FromSeconds(5) });

        var maOk = await obsProvider.TryAcquireHandleAsync("mariadb:obs-ok");
        maOk.IsSuccess.Should().BeTrue();
        await maOk.Value.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(500));

        obsRet = 0;
        (await obsProvider.TryAcquireHandleAsync("mariadb:obs-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
        (await obsProvider.TryAcquireHandleAsync("mariadb:obs-to", TimeSpan.FromMilliseconds(20))).Error.Should().Be(DistributedLockErrors.Timeout);

        recLogger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("mariadb:obs-ok"));
        longMetrics.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("provider") == "mariadb");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.wait_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "mariadb");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.hold_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "mariadb");
    }

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Enqueue((logLevel, formatter(state, exception)));
    }

    private static MySqlException CreateMySqlException(int errorCode)
    {
        foreach (var ctor in typeof(MySqlException).GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public))
        {
            var parameters = ctor.GetParameters();
            if (parameters.Length == 2 && parameters[0].ParameterType == typeof(MySqlErrorCode) && parameters[1].ParameterType == typeof(string))
            {
                return (MySqlException)ctor.Invoke([(MySqlErrorCode)errorCode, "Simulated MariaDB user-lock deadlock"]);
            }

            if (parameters.Length == 3 && parameters[0].ParameterType == typeof(MySqlErrorCode) && parameters[1].ParameterType == typeof(string) && parameters[2].ParameterType == typeof(string))
            {
                return (MySqlException)ctor.Invoke([(MySqlErrorCode)errorCode, "40001", "Simulated MariaDB user-lock deadlock"]);
            }
        }

        throw new InvalidOperationException("Unable to construct MySqlException for unit test.");
    }
}
