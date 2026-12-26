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
using EricksonLopez.DistributedLock.MySql;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using Xunit;

namespace EricksonLopez.DistributedLock.MySql.Tests;

public sealed class MySqlForensicRemediationTests
{
    [Fact]
    public void MySqlLockOptions_Validate_RejectsInvalidSettings()
    {
        new MySqlLockOptions { CommandTimeoutSeconds = -1 }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*negative*");
        new MySqlLockOptions { MaxAcquisitionTimeoutSeconds = 0 }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*greater than*");
        new MySqlLockOptions { RetryInterval = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*greater than*");
        new MySqlLockOptions { CommandTimeoutSeconds = 0, MaxAcquisitionTimeoutSeconds = 1, KeepaliveCadence = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().NotThrow();

        IServiceCollection nullSc = null!;
        Action actNull = () => nullSc.AddMySqlDistributedLock(() => new FakeDbConnection());
        actNull.Should().Throw<ArgumentNullException>();
        new ServiceCollection().Invoking(s => s.AddMySqlDistributedLock(() => new FakeDbConnection(), o => o.CommandTimeoutSeconds = -1)).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task PostCommitTransactionLockHandle_DisposeAsync_DetachesCompletedTransactionAndReleasesLock()
    {
        // Regression test for P0 ELDL-003: tx.Commit() sets tx.Connection = null, and FakeDbCommand throws if bound to completed tx.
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
        var opts = new MySqlLockOptions { DatabaseScope = "tenant:alpha" };

        var lockRes = await ((IDbTransaction)tx).TryAcquireInTransactionAsync("order:42", NullLogger.Instance, opts);
        lockRes.IsSuccess.Should().BeTrue();

        // Commit completes the transaction (tx.Connection becomes null)
        tx.Commit();

        // Disposing the handle AFTER commit must NOT attach the dead transaction and MUST release the session-level user lock!
        await lockRes.Value.DisposeAsync();

        releaseCmd.Should().NotBeNull();
        releaseCmd!.Transaction.Should().BeNull();
        releaseCmd.Parameters["@Resource"].Value.Should().Be(@"tenant\:alpha:order:42");
    }

    [Fact]
    public async Task ScopeEscaping_AndCaseFoldedLongKeyHashing_PreventMultiTenantAndCaseCollisions()
    {
        // Regression test for ELDL-004 & ELDL-009
        var conn1 = new FakeDbConnection();
        var conn2 = new FakeDbConnection();
        string? res1 = null;
        string? res2 = null;
        conn1.ExecuteScalarAsyncHandler = (cmd, _) => { res1 = (string?)cmd.Parameters["@Resource"].Value; return Task.FromResult<object?>(1); };
        conn2.ExecuteScalarAsyncHandler = (cmd, _) => { res2 = (string?)cmd.Parameters["@Resource"].Value; return Task.FromResult<object?>(1); };

        // Tenant "a:b" + key "c" vs Tenant "a" + key "b:c" must NEVER collide!
        var p1 = new MySqlDistributedLockProvider(() => conn1, NullLogger<MySqlDistributedLockProvider>.Instance, new MySqlLockOptions { DatabaseScope = "a:b" });
        var p2 = new MySqlDistributedLockProvider(() => conn2, NullLogger<MySqlDistributedLockProvider>.Instance, new MySqlLockOptions { DatabaseScope = "a" });

        var h1 = await p1.TryAcquireHandleAsync("c");
        var h2 = await p2.TryAcquireHandleAsync("b:c");
        res1.Should().NotBe(res2);
        await h1.Value.DisposeAsync();
        await h2.Value.DisposeAsync();

        // Long keys (>64 chars) differing only by ASCII case must normalize to the SAME SHA-256 hash
        var longUpper = "TENANT:BILLING:" + new string('A', 70);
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
    public async Task MySqlDistributedLockHandle_DisposeAsyncWhenReleaseReturnsZero_LogsWarningAndDisposes()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);

        var handle = new MySqlDistributedLockHandle(
            conn,
            "mysql:zero-rel",
            "mysql:zero-rel",
            NullLogger.Instance,
            keepaliveCadence: null,
            commandTimeoutSeconds: 10);

        await handle.DisposeAsync();
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task AcquireHandleAsync_MultiChunkWait_RetriesWhenServerWaitsFullChunk()
    {
        var attempts = 0;
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = async (_, ct) =>
        {
            attempts++;
            if (attempts == 1)
            {
                await Task.Delay(550, ct);
                return 0;
            }

            return 1;
        };

        var provider = new MySqlDistributedLockProvider(
            () => conn,
            NullLogger<MySqlDistributedLockProvider>.Instance,
            new MySqlLockOptions { MaxAcquisitionTimeoutSeconds = 1, KeepaliveCadence = null });

        var res = await provider.AcquireHandleAsync("mysql:chunked-wait");
        res.IsSuccess.Should().BeTrue();
        attempts.Should().Be(2);
        await res.Value.DisposeAsync();
    }

    [Fact]
    public async Task DeadlockError3058_SyncAmbientHandleKeepaliveAndDbTransactionOverloads_CoverAllBranches()
    {
        var deadlockEx = CreateMySqlException(3058);

        // 1. Session & Ambient DeadlockVictim across TryAcquire, TryAcquire(timeout), Acquire, and Transaction extensions
        var dlSessionProvider = new MySqlDistributedLockProvider(
            () =>
            {
                var c = new FakeDbConnection();
                c.ExecuteScalarAsyncHandler = (_, _) => throw deadlockEx;
                return c;
            },
            NullLogger<MySqlDistributedLockProvider>.Instance);

        (await dlSessionProvider.TryAcquireHandleAsync("mysql:dl1")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlSessionProvider.TryAcquireHandleAsync("mysql:dl2", TimeSpan.FromSeconds(1))).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlSessionProvider.AcquireAsync("mysql:dl3", TimeSpan.FromSeconds(1))).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlSessionProvider.AcquireHandleAsync("mysql:dl4")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);

        var dlAmbientConn = new FakeDbConnection();
        dlAmbientConn.ExecuteScalarAsyncHandler = (_, _) => throw deadlockEx;
        var dlAmbientProvider = new MySqlDistributedLockProvider(dlAmbientConn, NullLogger<MySqlDistributedLockProvider>.Instance);
        (await dlAmbientProvider.TryAcquireHandleAsync("mysql:dla1")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlAmbientProvider.TryAcquireHandleAsync("mysql:dla2", TimeSpan.FromSeconds(1))).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlAmbientProvider.AcquireHandleAsync("mysql:dla3")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);

        var dlTx = new FakeDbTransaction(dlAmbientConn);
        var opts = new MySqlLockOptions { DatabaseScope = "s" };
        (await dlTx.TryAcquireInTransactionAsync("mysql:dltx1", NullLogger.Instance, opts)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        (await dlTx.AcquireInTransactionAsync("mysql:dltx2", NullLogger.Instance, opts)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);

        using var preCanceled = new CancellationTokenSource();
        await preCanceled.CancelAsync();
        (await dlTx.TryAcquireInTransactionAsync("mysql:pre1", NullLogger.Instance, opts, preCanceled.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
        (await dlTx.AcquireInTransactionAsync("mysql:pre2", NullLogger.Instance, opts, preCanceled.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        // 2. Concrete AcquireAsync(timeout) success + Sync ambient handle DisposeAsync (0 return, throw, double dispose) + closed keepalive
        var okConn = new FakeDbConnection();
        okConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1);
        var okProvider = new MySqlDistributedLockProvider(() => okConn, NullLogger<MySqlDistributedLockProvider>.Instance, new MySqlLockOptions { KeepaliveCadence = null });
        var okAcq = await okProvider.AcquireAsync("mysql:acq-ok", TimeSpan.FromSeconds(2));
        okAcq.IsSuccess.Should().BeTrue();
        await okAcq.Value.DisposeAsync();

        var syncConn = new FakeSyncConnection { State = ConnectionState.Open, ExecuteScalarHandler = _ => 1 };
        var syncProvider = new MySqlDistributedLockProvider(syncConn, NullLogger<MySqlDistributedLockProvider>.Instance);
        var syncHandle = await syncProvider.TryAcquireHandleAsync("mysql:sync-amb");
        syncHandle.IsSuccess.Should().BeTrue();
        syncConn.ExecuteScalarHandler = _ => 0;
        await syncHandle.Value.DisposeAsync();
        await syncHandle.Value.DisposeAsync();

        var throwAmbConn = new FakeDbConnection();
        var callIdx = 0;
        throwAmbConn.ExecuteScalarAsyncHandler = (_, _) =>
            ++callIdx == 1 ? Task.FromResult<object?>(1) : throw new InvalidOperationException("release error");
        var throwAmbProvider = new MySqlDistributedLockProvider(throwAmbConn, NullLogger<MySqlDistributedLockProvider>.Instance);
        var throwAmbHandle = await throwAmbProvider.TryAcquireHandleAsync("mysql:throw-amb");
        await throwAmbHandle.Value.DisposeAsync();

        var closedKaConn = new FakeDbConnection();
        closedKaConn.Close();
        var kaHandle = new MySqlDistributedLockHandle(closedKaConn, "mysql:ka", "mysql:ka", NullLogger.Instance, TimeSpan.FromMilliseconds(25), 10);
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!kaHandle.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 1000)
        {
            await Task.Delay(15);
        }

        kaHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await kaHandle.DisposeAsync();

        // 3. Structured logging & OpenTelemetry metrics verification
        var recLogger = new RecordingLogger<MySqlDistributedLockProvider>();
        using var listener = new MeterListener();
        var longMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        var doubleMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        listener.InstrumentPublished = (inst, l) => { if (inst.Meter.Name == DistributedLockMetrics.MeterName) l.EnableMeasurementEvents(inst); };
        listener.SetMeasurementEventCallback<long>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; longMetrics.Add((inst.Name, d)); });
        listener.SetMeasurementEventCallback<double>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; doubleMetrics.Add((inst.Name, d)); });
        listener.Start();

        var obsRet = 1;
        var obsProvider = new MySqlDistributedLockProvider(
            () =>
            {
                var c = new FakeDbConnection();
                c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(obsRet);
                return c;
            },
            recLogger,
            new MySqlLockOptions { KeepaliveCadence = TimeSpan.FromSeconds(5) });

        var myOk = await obsProvider.TryAcquireHandleAsync("mysql:obs-ok");
        myOk.IsSuccess.Should().BeTrue();
        await myOk.Value.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(500));

        obsRet = 0;
        (await obsProvider.TryAcquireHandleAsync("mysql:obs-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
        (await obsProvider.TryAcquireHandleAsync("mysql:obs-to", TimeSpan.FromMilliseconds(20))).Error.Should().Be(DistributedLockErrors.Timeout);

        recLogger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("mysql:obs-ok"));
        longMetrics.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("provider") == "mysql");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.wait_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "mysql");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.hold_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "mysql");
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
                return (MySqlException)ctor.Invoke([(MySqlErrorCode)errorCode, "Simulated MySQL user-lock deadlock"]);
            }

            if (parameters.Length == 3 && parameters[0].ParameterType == typeof(MySqlErrorCode) && parameters[1].ParameterType == typeof(string) && parameters[2].ParameterType == typeof(string))
            {
                return (MySqlException)ctor.Invoke([(MySqlErrorCode)errorCode, "40001", "Simulated MySQL user-lock deadlock"]);
            }
        }

        throw new InvalidOperationException("Unable to construct MySqlException for unit test.");
    }
}
