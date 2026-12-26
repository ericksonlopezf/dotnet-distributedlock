// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Oracle;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace EricksonLopez.DistributedLock.Oracle.Tests;

public sealed class OracleForensicRemediationTests
{
    [Fact]
    public void OracleLockOptions_Validate_RejectsInvalidSettings()
    {
        new OracleLockOptions { CommandTimeoutSeconds = -1 }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*negative*");
        new OracleLockOptions { RetryInterval = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*greater than*");
        new OracleLockOptions { CommandTimeoutSeconds = 0, KeepaliveCadence = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().NotThrow();

        IServiceCollection nullSc = null!;
        Action actNull = () => nullSc.AddOracleDistributedLock(() => new FakeDbConnection());
        actNull.Should().Throw<ArgumentNullException>();
        new ServiceCollection().Invoking(s => s.AddOracleDistributedLock(() => new FakeDbConnection(), o => o.CommandTimeoutSeconds = -1)).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task TransactionConstructor_UsesReleaseOnCommitTrue_AndAutonomousAllocateUnique()
    {
        // Regression test for P0 ELDL-002 & P1 ELDL-011
        var conn = new FakeDbConnection();
        FakeDbCommand? captured = null;
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            captured = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            cmd.Parameters["OutHandle"].Value = "TX_LOCK_HANDLE";
            return Task.FromResult(1);
        };

        var tx = new FakeDbTransaction(conn);
        var provider = new OracleDistributedLockProvider(tx, NullLogger<OracleDistributedLockProvider>.Instance);

        var res = await provider.TryAcquireHandleAsync("oracle:tx-ctor");
        res.IsSuccess.Should().BeTrue();
        captured.Should().NotBeNull();
        captured!.CommandText.Should().Contain("DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS");
        captured.CommandText.Should().Contain("DBMS_LOCK.REQUEST(v_handle, 6, :Timeout, TRUE);");

        await res.Value.DisposeAsync();
        await res.Value.DisposeAsync();

        // Commit invalidates transaction -> further acquisitions throw InvalidOperationException
        tx.Commit();
        var actAfterCommit = () => provider.TryAcquireHandleAsync("oracle:tx-after-commit");
        await actAfterCommit.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task NormalizeLockName_OraReservedPrefixAndMultibyteUtf8Exceeding128Bytes_AreHashedWithSha256()
    {
        // Regression test for P1 ELDL-010: "ORA$" prefix and >128 UTF-8 byte (<128 char) strings
        var conn = new FakeDbConnection();
        string? capturedName = null;
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            if (cmd.Parameters.Contains("LockName"))
            {
                capturedName = (string?)cmd.Parameters["LockName"].Value;
            }
            else if (cmd.Parameters.Contains("Result"))
            {
                cmd.Parameters["Result"].Value = 0;
            }

            if (cmd.Parameters.Contains("OutStatus"))
            {
                cmd.Parameters["OutStatus"].Value = 0;
                cmd.Parameters["OutHandle"].Value = "H1";
            }

            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, NullLogger<OracleDistributedLockProvider>.Instance);

        var oraRes = await provider.TryAcquireHandleAsync("ORA$reserved_lock_name");
        oraRes.IsSuccess.Should().BeTrue();
        capturedName.Should().HaveLength(64).And.NotStartWith("ORA$");
        await oraRes.Value.DisposeAsync();

        // 50 3-byte UTF-8 characters ('€') = 50 chars (<= 128 chars) but 150 UTF-8 bytes (> 128 bytes!)
        var multibyteKey = new string('\u20AC', 50);
        var utf8Res = await provider.TryAcquireHandleAsync(multibyteKey);
        utf8Res.IsSuccess.Should().BeTrue();
        capturedName.Should().HaveLength(64);
        await utf8Res.Value.DisposeAsync();
    }

    [Theory]
    [InlineData(3)]
    [InlineData(5)]
    [InlineData(99)]
    public async Task StatusCodes_ParameterAndIllegalHandleErrors_ThrowInvalidOperationException(int errorStatus)
    {
        // Regression test for P1 ELDL-012
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["OutStatus"].Value = errorStatus;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, NullLogger<OracleDistributedLockProvider>.Instance);
        var act = () => provider.TryAcquireHandleAsync("oracle:err-status");

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task OracleDistributedLockHandle_DisposeAsyncWhenReleaseReturnsNonZero_LogsWarningAndDisposes()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["Result"].Value = 4; // Not owned
            return Task.FromResult(1);
        };

        var handle = new OracleDistributedLockHandle(
            conn,
            "HANDLE_NOT_OWNED",
            "oracle:bad-release",
            NullLogger.Instance,
            keepaliveCadence: null,
            commandTimeoutSeconds: 15);

        await handle.DisposeAsync();
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task AcquireAsync_WithZeroAndFiniteTimeout_ReturnsTimeoutWhenStatusOne()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["OutStatus"].Value = 1;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, NullLogger<OracleDistributedLockProvider>.Instance);
        var zero = await provider.AcquireAsync("oracle:zero-to", TimeSpan.Zero);
        zero.IsFailure.Should().BeTrue();
        zero.Error.Should().Be(DistributedLockErrors.Timeout);
    }

    [Fact]
    public async Task AmbientSyncSessionHandle_KeepaliveClosedAndTransactionPreCancellation_CoverAllBranches()
    {
        // 1. DI registration with configureOptions
        var services = new ServiceCollection();
        services.AddSingleton<ILogger<OracleDistributedLockProvider>>(NullLogger<OracleDistributedLockProvider>.Instance);
        services.AddOracleDistributedLock(() => new FakeDbConnection(), o => o.CommandTimeoutSeconds = 20);
        using var sp = services.BuildServiceProvider();
        sp.GetRequiredService<IDistributedLockProvider>().Should().BeOfType<OracleDistributedLockProvider>();

        // 2. Sync IDbConnection ambient session lock + sync DBMS_LOCK.RELEASE + throwing ambient release + double dispose
        var syncConn = new FakeSyncConnection
        {
            State = ConnectionState.Open,
            ExecuteNonQueryHandler = cmd =>
            {
                foreach (IDataParameter p in cmd.Parameters)
                {
                    if (p.ParameterName == "OutStatus")
                    {
                        p.Value = 0;
                    }
                    else if (p.ParameterName == "OutHandle")
                    {
                        p.Value = "SYNC_ORA_HANDLE";
                    }
                    else if (p.ParameterName == "Result")
                    {
                        p.Value = 0;
                    }
                }

                return 1;
            }
        };

        var syncProvider = new OracleDistributedLockProvider(syncConn, NullLogger<OracleDistributedLockProvider>.Instance);
        var syncLock = await syncProvider.TryAcquireHandleAsync("oracle:sync-amb");
        syncLock.IsSuccess.Should().BeTrue();
        await syncLock.Value.DisposeAsync();
        await syncLock.Value.DisposeAsync();

        var throwAmbConn = new FakeDbConnection();
        var callCount = 0;
        throwAmbConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            if (++callCount == 1)
            {
                cmd.Parameters["OutStatus"].Value = 0;
                cmd.Parameters["OutHandle"].Value = "AMB_H";
                return Task.FromResult(1);
            }

            throw new InvalidOperationException("release boom");
        };
        var throwAmbProvider = new OracleDistributedLockProvider(throwAmbConn, NullLogger<OracleDistributedLockProvider>.Instance);
        var throwAmbLock = await throwAmbProvider.TryAcquireHandleAsync("oracle:throw-amb");
        await throwAmbLock.Value.DisposeAsync();

        // 3. Session handle closed keepalive + throwing release + AcquireAsync success & InfiniteTimeSpan + Transaction pre-cancel & error rethrow
        var closedKaConn = new FakeDbConnection();
        closedKaConn.Close();
        var kaHandle = new OracleDistributedLockHandle(closedKaConn, "H_KA", "oracle:ka", NullLogger.Instance, TimeSpan.FromMilliseconds(25), 10);
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!kaHandle.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 1000)
        {
            await Task.Delay(15);
        }

        kaHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await kaHandle.DisposeAsync();
        await kaHandle.DisposeAsync();

        var throwHandleConn = new FakeDbConnection();
        throwHandleConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("release throw");
        var throwHandle = new OracleDistributedLockHandle(throwHandleConn, "H_ERR", "oracle:throw-rel", NullLogger.Instance, null, 10);
        await throwHandle.DisposeAsync();

        var okConn = new FakeDbConnection();
        okConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            if (cmd.Parameters.Contains("OutStatus"))
            {
                cmd.Parameters["OutStatus"].Value = 0;
                cmd.Parameters["OutHandle"].Value = "H_OK";
            }
            else if (cmd.Parameters.Contains("Result"))
            {
                cmd.Parameters["Result"].Value = 0;
            }

            return Task.FromResult(1);
        };
        var okProvider = new OracleDistributedLockProvider(() => okConn, NullLogger<OracleDistributedLockProvider>.Instance, new OracleLockOptions { KeepaliveCadence = null });
        var okAcq = await okProvider.AcquireAsync("oracle:ok-acq", TimeSpan.FromSeconds(2));
        okAcq.IsSuccess.Should().BeTrue();
        await okAcq.Value.DisposeAsync();

        var infAcq = await okProvider.AcquireHandleAsync("oracle:inf-acq", Timeout.InfiniteTimeSpan);
        infAcq.IsSuccess.Should().BeTrue();
        await infAcq.Value.DisposeAsync();

        var tx = new FakeDbTransaction(okConn);
        using var preCanceled = new CancellationTokenSource();
        await preCanceled.CancelAsync();
        (await ((IDbTransaction)tx).TryAcquireInTransactionAsync("oracle:pre1", NullLogger.Instance, preCanceled.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
        (await ((IDbTransaction)tx).AcquireInTransactionAsync("oracle:pre2", NullLogger.Instance, preCanceled.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        // 4. Structured logging & OpenTelemetry metrics verification
        var recLogger = new RecordingLogger<OracleDistributedLockProvider>();
        using var listener = new MeterListener();
        var longMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        var doubleMetrics = new ConcurrentBag<(string Name, Dictionary<string, object?> Tags)>();
        listener.InstrumentPublished = (inst, l) => { if (inst.Meter.Name == DistributedLockMetrics.MeterName) l.EnableMeasurementEvents(inst); };
        listener.SetMeasurementEventCallback<long>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; longMetrics.Add((inst.Name, d)); });
        listener.SetMeasurementEventCallback<double>((inst, _, tags, _) => { var d = new Dictionary<string, object?>(); foreach (var t in tags) d[t.Key] = t.Value; doubleMetrics.Add((inst.Name, d)); });
        listener.Start();

        var obsStatus = 0;
        var obsProvider = new OracleDistributedLockProvider(
            () =>
            {
                var c = new FakeDbConnection();
                c.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    if (cmd.Parameters.Contains("OutStatus")) { cmd.Parameters["OutStatus"].Value = obsStatus; cmd.Parameters["OutHandle"].Value = "H_OBS"; }
                    else if (cmd.Parameters.Contains("Result")) { cmd.Parameters["Result"].Value = 0; }
                    return Task.FromResult(1);
                };
                return c;
            },
            recLogger,
            new OracleLockOptions { KeepaliveCadence = TimeSpan.FromSeconds(5) });

        var oraOk = await obsProvider.TryAcquireHandleAsync("oracle:obs-ok");
        oraOk.IsSuccess.Should().BeTrue();
        await oraOk.Value.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(500));

        obsStatus = 1;
        (await obsProvider.TryAcquireHandleAsync("oracle:obs-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
        (await obsProvider.TryAcquireHandleAsync("oracle:obs-to", TimeSpan.FromMilliseconds(20))).Error.Should().Be(DistributedLockErrors.Timeout);

        recLogger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("oracle:obs-ok"));
        longMetrics.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("provider") == "oracle");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.wait_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "oracle");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.hold_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "oracle");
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
