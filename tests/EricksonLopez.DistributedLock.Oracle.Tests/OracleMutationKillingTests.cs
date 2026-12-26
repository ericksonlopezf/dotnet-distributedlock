// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Oracle;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace EricksonLopez.DistributedLock.Oracle.Tests;

public sealed class OracleMutationKillingTests
{
    [Fact]
    public void OracleLockOptions_AndExtensions_ValidateAllBoundaries()
    {
        var ok = new OracleLockOptions
        {
            CommandTimeoutSeconds = 0,
            RetryInterval = TimeSpan.FromTicks(1),
            KeepaliveCadence = TimeSpan.FromSeconds(10),
            BackoffJitter = false
        };
        ok.Validate();
        ok.CommandTimeoutSeconds.Should().Be(0);
        ok.RetryInterval.Should().Be(TimeSpan.FromTicks(1));
        ok.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(10));
        ok.BackoffJitter.Should().BeFalse();

        var defaults = new OracleLockOptions();
        defaults.CommandTimeoutSeconds.Should().Be(30);
        defaults.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(10));
        defaults.RetryInterval.Should().Be(TimeSpan.FromMilliseconds(50));
        defaults.BackoffJitter.Should().BeTrue();

        Action actNegCmd = () => new OracleLockOptions { CommandTimeoutSeconds = -1 }.Validate();
        actNegCmd.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("CommandTimeoutSeconds");

        Action actZeroRetry = () => new OracleLockOptions { RetryInterval = TimeSpan.Zero }.Validate();
        actZeroRetry.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("RetryInterval");

        Action actNullSvc = () => ((IServiceCollection)null!).AddOracleDistributedLock("   ");
        actNullSvc.Should().Throw<ArgumentNullException>().WithParameterName("services");

        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddOracleDistributedLock(() => new FakeDbConnection(), o => o.CommandTimeoutSeconds = 0);
        using var sp = services.BuildServiceProvider();
        sp.GetRequiredService<IDistributedLockProvider>().Should().BeOfType<OracleDistributedLockProvider>();
    }

    [Fact]
    public async Task OracleDistributedLockProvider_ConstructorsAndLockNameNormalization_CoverAllCases()
    {
        var conn = new FakeDbConnection();
        var bad = new OracleLockOptions { CommandTimeoutSeconds = -1 };
        var logger = NullLogger<OracleDistributedLockProvider>.Instance;

        Action actConnBad = () => _ = new OracleDistributedLockProvider(conn, logger, bad);
        actConnBad.Should().Throw<ArgumentOutOfRangeException>();

        Action actFacBad = () => _ = new OracleDistributedLockProvider(() => conn, logger, bad);
        actFacBad.Should().Throw<ArgumentOutOfRangeException>();

        var capturedNames = new List<string>();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            if (cmd.Parameters.Contains("LockName"))
            {
                capturedNames.Add((string)cmd.Parameters["LockName"].Value!);
            }
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var p = new OracleDistributedLockProvider(() => conn, logger, new OracleLockOptions { KeepaliveCadence = null });

        // Reserved ORA$ and lowercase ora$ must be SHA-256 hashed
        await (await p.TryAcquireHandleAsync("ORA$RESERVED")).Value.DisposeAsync();
        await (await p.TryAcquireHandleAsync("ora$lower")).Value.DisposeAsync();

        // Exact 128 UTF-8 bytes preserved; 130 UTF-8 bytes (multi-byte char) hashed
        var exact128 = new string('A', 128);
        await (await p.TryAcquireHandleAsync(exact128)).Value.DisposeAsync();
        var multiByte130 = new string('\u00E9', 65); // 65 chars * 2 bytes = 130 UTF-8 bytes
        Encoding.UTF8.GetByteCount(multiByte130).Should().Be(130);
        await (await p.TryAcquireHandleAsync(multiByte130)).Value.DisposeAsync();

        capturedNames[0].Should().HaveLength(64).And.NotStartWith("ORA$");
        capturedNames[1].Should().HaveLength(64).And.NotStartWith("ora$");
        capturedNames[2].Should().Be(exact128);
        capturedNames[3].Should().HaveLength(64).And.NotBe(multiByte130);
    }

    [Fact]
    public async Task OracleDistributedLockProvider_IsolatedMetricsLogsAndStatuses_CoverAllPaths()
    {
        var logger = new RecordingLogger<OracleDistributedLockProvider>(debugEnabled: true);

        // 1. Pre-canceled session & ambient
        using (var preCts = new CancellationTokenSource())
        {
            await preCts.CancelAsync();

            using (var m = new MetricsRecorder())
            {
                var p = new OracleDistributedLockProvider(() => new FakeDbConnection(), logger);
                (await p.TryAcquireHandleAsync("or:pre1", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                var p = new OracleDistributedLockProvider(() => new FakeDbConnection(), logger);
                (await p.TryAcquireHandleAsync("or:pre2", TimeSpan.FromSeconds(1), preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                var p = new OracleDistributedLockProvider(() => new FakeDbConnection(), logger);
                (await p.AcquireHandleAsync("or:pre3", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                var p = new OracleDistributedLockProvider(new FakeDbConnection(), logger);
                (await p.TryAcquireHandleAsync("or:apre1", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                var p = new OracleDistributedLockProvider(new FakeDbConnection(), logger);
                (await p.TryAcquireHandleAsync("or:apre2", TimeSpan.FromSeconds(1), preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                var p = new OracleDistributedLockProvider(new FakeDbConnection(), logger);
                (await p.AcquireHandleAsync("or:apre3", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }
        }

        // 2. Session status 0, status 4 (already owned), status 1 (already held), status 2 (deadlock), status 3/5 (error), open-cancel, unexpected error
        foreach (var okStatus in new[] { 0, 4 })
        {
            using var m = new MetricsRecorder();
            var c = new FakeDbConnection();
            c.ExecuteNonQueryAsyncHandler = (cmd, _) =>
            {
                cmd.Parameters["OutStatus"].Value = okStatus;
                cmd.Parameters["OutHandle"].Value = "H_OK_" + okStatus;
                return Task.FromResult(1);
            };
            var p = new OracleDistributedLockProvider(() => c, logger, new OracleLockOptions { KeepaliveCadence = null });
            var r = await p.TryAcquireHandleAsync($"or:s-ok-{okStatus}");
            r.IsSuccess.Should().BeTrue();
            c.DisposeAsyncCallCount.Should().Be(0);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains($"or:s-ok-{okStatus}", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
            c.DisposeAsyncCallCount.Should().Be(1);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 1; return Task.FromResult(1); } };
            var p = new OracleDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("or:s-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            c.DisposeAsyncCallCount.Should().Be(1);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 2; return Task.FromResult(1); } };
            var p = new OracleDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("or:s-dl")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        foreach (var badStatus in new[] { 3, 5, 99 })
        {
            using var m = new MetricsRecorder();
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = badStatus; return Task.FromResult(1); } };
            var p = new OracleDistributedLockProvider(() => c, logger);
            await FluentActions.Awaiting(() => p.TryAcquireHandleAsync($"or:s-st-{badStatus}"))
                .Should().ThrowAsync<InvalidOperationException>().WithMessage($"*{badStatus}*or:s-st-{badStatus}*");
            c.DisposeAsyncCallCount.Should().Be(1);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            var c = new FakeDbConnection();
            c.SetState(ConnectionState.Closed);
            c.OpenAsyncHandler = _ => { midCts.Cancel(); return Task.CompletedTask; };
            var p = new OracleDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("or:s-open-c", midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            c.CommandsCreated.Should().BeEmpty();
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("or-boom") };
            var p = new OracleDistributedLockProvider(() => c, logger);
            await FluentActions.Awaiting(() => p.TryAcquireHandleAsync("or:s-ex")).Should().ThrowAsync<InvalidOperationException>();
            c.DisposeAsyncCallCount.Should().Be(1);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("or:s-ex", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        // 3. Session 3-arg timeout & blocking AcquireHandleAsync (2-arg + 3-arg)
        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 0; return Task.FromResult(1); } };
            var p = new OracleDistributedLockProvider(() => c, logger, new OracleLockOptions { KeepaliveCadence = null });
            var r = await p.TryAcquireHandleAsync("or:ts-ok", TimeSpan.FromSeconds(2));
            r.IsSuccess.Should().BeTrue();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("or:ts-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 1; return Task.FromResult(1); } };
            var p = new OracleDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("or:ts-to", TimeSpan.FromSeconds(2))).Error.Should().Be(DistributedLockErrors.Timeout);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 2; return Task.FromResult(1); } };
            var p = new OracleDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("or:ts-dl", TimeSpan.FromSeconds(2))).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("or-ts-boom") };
            var p = new OracleDistributedLockProvider(() => c, logger);
            await FluentActions.Awaiting(() => p.TryAcquireHandleAsync("or:ts-ex", TimeSpan.FromSeconds(2))).Should().ThrowAsync<InvalidOperationException>();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("or:ts-ex", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 0; return Task.FromResult(1); } };
            var p = new OracleDistributedLockProvider(() => c, logger, new OracleLockOptions { KeepaliveCadence = null });
            var r = await p.AcquireHandleAsync("or:bs-ok");
            r.IsSuccess.Should().BeTrue();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("or:bs-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 2; return Task.FromResult(1); } };
            var p = new OracleDistributedLockProvider(() => c, logger);
            (await p.AcquireHandleAsync("or:bs-dl")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("or-bs-boom") };
            var p = new OracleDistributedLockProvider(() => c, logger);
            await FluentActions.Awaiting(() => p.AcquireHandleAsync("or:bs-ex")).Should().ThrowAsync<InvalidOperationException>();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("or:bs-ex", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        // 4. Ambient DbConnection + SyncConnection acquisition & disposal (double dispose, closed skip, warning)
        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 0; cmd.Parameters["OutHandle"].Value = "AMB_H1"; return Task.FromResult(1); } };
            var p = new OracleDistributedLockProvider(c, logger);
            var r = await p.TryAcquireHandleAsync("or:amb-ok");
            r.IsSuccess.Should().BeTrue();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("or:amb-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
            await r.Value.DisposeAsync();
            c.CommandsCreated.FindAll(cmd => cmd.CommandText.Contains("DBMS_LOCK.RELEASE", StringComparison.Ordinal)).Should().ContainSingle();
            var relCmd = c.CommandsCreated[^1];
            relCmd.Parameters["LockHandle"].Value.Should().Be("AMB_H1");
            relCmd.Parameters.Contains("Result").Should().BeTrue();
            relCmd.Parameters["Result"].ParameterName.Should().Be("Result");
            relCmd.CommandTimeout.Should().Be(30);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient);
        }

        // Null OutHandle returned from ALLOCATE_UNIQUE_AUTONOMOUS skips RELEASE
        {
            var nullHConn = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 0;
                    cmd.Parameters["OutHandle"].Value = null;
                    return Task.FromResult(1);
                }
            };
            var hNull = (await new OracleDistributedLockProvider(nullHConn, logger).TryAcquireHandleAsync("or:amb-nullh")).Value;
            await hNull.DisposeAsync();
            nullHConn.CommandsCreated.FindAll(x => x.CommandText.Contains("DBMS_LOCK.RELEASE", StringComparison.Ordinal)).Should().BeEmpty();
        }

        {
            var syncAmb = new FakeSyncConnection();
            syncAmb.ExecuteNonQueryHandler = cmd =>
            {
                if (cmd.CommandText.Contains("ALLOCATE_UNIQUE", StringComparison.Ordinal))
                {
                    ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 0;
                    ((IDbDataParameter)cmd.Parameters["OutHandle"]).Value = "SYNC_H1";
                    return 1;
                }

                throw new InvalidOperationException("sync amb rel boom");
            };
            var syncLog = new RecordingLogger<OracleDistributedLockProvider>();
            var p = new OracleDistributedLockProvider(syncAmb, syncLog, new OracleLockOptions { CommandTimeoutSeconds = 19 });
            var h = (await p.AcquireHandleAsync("or:sync-amb", TimeSpan.FromSeconds(1))).Value;
            await h.DisposeAsync();
            var rel = syncAmb.CommandsCreated[^1];
            rel.CommandText.Should().Contain("DBMS_LOCK.RELEASE");
            rel.CommandTimeout.Should().Be(19);
            ((IDbDataParameter)rel.Parameters["LockHandle"]).Value.Should().Be("SYNC_H1");
            rel.Parameters.Contains("Result").Should().BeTrue();
            ((IDbDataParameter)rel.Parameters["Result"]).ParameterName.Should().Be("Result");
            syncLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("or:sync-amb", StringComparison.Ordinal));

            // Null OutHandle on sync skips RELEASE
            var syncNullConn = new FakeSyncConnection();
            syncNullConn.ExecuteNonQueryHandler = cmd =>
            {
                ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 0;
                ((IDbDataParameter)cmd.Parameters["OutHandle"]).Value = null;
                return 1;
            };
            var hSyncNull = (await new OracleDistributedLockProvider(syncNullConn, syncLog).TryAcquireHandleAsync("or:sync-nullh")).Value;
            await hSyncNull.DisposeAsync();
            syncNullConn.CommandsCreated.FindAll(x => x.CommandText.Contains("DBMS_LOCK.RELEASE", StringComparison.Ordinal)).Should().BeEmpty();

            // Mid-loop cancellation on FakeSyncConnection + AcquireHandleAsync(timeout) timeout path
            using var syncMidCts = new CancellationTokenSource();
            var syncMidConn = new FakeSyncConnection();
            syncMidConn.ExecuteNonQueryHandler = _ => { syncMidCts.Cancel(); throw new OperationCanceledException(syncMidCts.Token); };
            var pMid = new OracleDistributedLockProvider(syncMidConn, syncLog);
            (await pMid.TryAcquireHandleAsync("or:sync-mid", syncMidCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            (await pMid.AcquireHandleAsync("or:sync-acq-mid", syncMidCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
        }

        // 5. Transaction-bound OracleDistributedLockProvider(IDbTransaction, ...) + remaining timeout / error / deadlock branches
        {
            var txConn = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 0; return Task.FromResult(1); } };
            var committedTx = new FakeDbTransaction(txConn);
            committedTx.Commit();
            Action actBadTx = () => _ = new OracleDistributedLockProvider(committedTx, logger);
            actBadTx.Should().Throw<ArgumentException>().WithMessage("*transaction connection cannot be null*");

            var validTx = new FakeDbTransaction(txConn);
            Action actBadOpts = () => _ = new OracleDistributedLockProvider(validTx, logger, new OracleLockOptions { CommandTimeoutSeconds = -1 });
            actBadOpts.Should().Throw<ArgumentOutOfRangeException>();

            var txProv = new OracleDistributedLockProvider(validTx, logger);

            using (var m = new MetricsRecorder())
            {
                var h = (await txProv.TryAcquireHandleAsync("or:tp-ok")).Value;
                txConn.CommandsCreated[^1].Transaction.Should().Be(validTx);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
                m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
                await h.DisposeAsync();
                m.Doubles.Count(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction).Should().Be(1);
                await h.DisposeAsync();
                txConn.CommandsCreated.FindAll(x => x.CommandText.Contains("DBMS_LOCK.RELEASE", StringComparison.Ordinal)).Should().BeEmpty();
                m.Doubles.Count(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction).Should().Be(1);
            }

            using (var m = new MetricsRecorder())
            {
                txConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 1; return Task.FromResult(1); };
                (await txProv.TryAcquireHandleAsync("or:tp-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
                m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            }

            using (var m = new MetricsRecorder())
            {
                using var txMid = new CancellationTokenSource();
                txConn.ExecuteNonQueryAsyncHandler = (_, _) => { txMid.Cancel(); throw new OperationCanceledException(txMid.Token); };
                (await txProv.TryAcquireHandleAsync("or:tp-mid", txMid.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                txConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("tp-boom");
                await FluentActions.Awaiting(() => txProv.TryAcquireHandleAsync("or:tp-err")).Should().ThrowAsync<InvalidOperationException>();
                logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("or:tp-err", StringComparison.Ordinal));
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
            }

            // Committed tx throws InvalidOperationException on TryAcquire
            validTx.Commit();
            await FluentActions.Awaiting(() => txProv.TryAcquireHandleAsync("or:tp-committed"))
                .Should().ThrowAsync<InvalidOperationException>().WithMessage("*committed, rolled back, or disposed*");

            // Sync transaction-bound OracleDistributedLockProvider(syncTx, logger)
            var syncTxConn = new FakeSyncConnection();
            syncTxConn.ExecuteNonQueryHandler = cmd => { ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 0; return 1; };
            var syncTx = syncTxConn.BeginTransaction();
            var syncTxProv = new OracleDistributedLockProvider(syncTx, logger);
            var hSyncTx = (await syncTxProv.TryAcquireHandleAsync("or:tp-sync")).Value;
            syncTxConn.CommandsCreated[^1].Transaction.Should().Be(syncTx);
            await hSyncTx.DisposeAsync();

            // Multi-chunk retry success (kills chunkSeconds / 0.5 & stopwatch.Elapsed < timeout)
            var retryOkConn = new FakeDbConnection();
            var retryOkCalls = 0;
            retryOkConn.ExecuteNonQueryAsyncHandler = async (cmd, ct) =>
            {
                if (Interlocked.Increment(ref retryOkCalls) == 1)
                {
                    cmd.Parameters["OutStatus"].Value = 1;
                    await Task.Delay(1550, ct);
                    return 1;
                }

                cmd.Parameters["OutStatus"].Value = 0;
                return 1;
            };
            var retryOkProv = new OracleDistributedLockProvider(() => retryOkConn, logger, new OracleLockOptions { KeepaliveCadence = null });
            var retryOkRes = await retryOkProv.TryAcquireHandleAsync("or:retry-ok", TimeSpan.FromMilliseconds(2900));
            retryOkRes.IsSuccess.Should().BeTrue();
            retryOkCalls.Should().Be(2);
            await retryOkRes.Value.DisposeAsync();

            // Multi-chunk elapsed timeout (540ms + 540ms > 990ms -> returns Timeout without Call 3)
            var chunkCalls = 0;
            var chunkProv = new OracleDistributedLockProvider(() =>
            {
                var conn = new FakeDbConnection();
                conn.ExecuteNonQueryAsyncHandler = async (cmd, ct) =>
                {
                    var n = Interlocked.Increment(ref chunkCalls);
                    if (n > 2)
                    {
                        throw new InvalidOperationException("Infinite timeout loop detected.");
                    }

                    cmd.Parameters["OutStatus"].Value = 1;
                    await Task.Delay(540, ct);
                    return 1;
                };
                return conn;
            }, logger);
            (await chunkProv.TryAcquireHandleAsync("or:elapsed-to", TimeSpan.FromMilliseconds(990))).Error.Should().Be(DistributedLockErrors.Timeout);
            chunkCalls.Should().Be(2);

            // OpenAsync exhausting budget triggers remaining <= 0 before ExecuteRequestLockAsync
            var slowOpenConn = new FakeDbConnection();
            slowOpenConn.SetState(ConnectionState.Closed);
            slowOpenConn.OpenAsyncHandler = async ct => await Task.Delay(80, ct);
            slowOpenConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 0; return Task.FromResult(1); };
            var slowOpenProv = new OracleDistributedLockProvider(() => slowOpenConn, logger);
            (await slowOpenProv.TryAcquireHandleAsync("or:open-rem0", TimeSpan.FromMilliseconds(40))).Error.Should().Be(DistributedLockErrors.Timeout);
            slowOpenConn.CommandsCreated.Should().BeEmpty();

            (await new OracleDistributedLockProvider(() => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 1; return Task.FromResult(1); } }, logger).AcquireHandleAsync("or:acq-finite-to", TimeSpan.FromSeconds(1))).Error.Should().Be(DistributedLockErrors.Timeout);
            (await new OracleDistributedLockProvider(() => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 1; return Task.FromResult(1); } }, logger).TryAcquireHandleAsync("or:zero-to", TimeSpan.Zero)).Error.Should().Be(DistributedLockErrors.Timeout);
        }
    }

    [Fact]
    public async Task OracleDistributedLockHandle_KeepaliveAndReleaseDiagnostics_CoverAllPaths()
    {
        Action actBadTimeout = () => _ = new OracleDistributedLockHandle(
            new FakeDbConnection(), "H", "r", NullLogger.Instance, commandTimeoutSeconds: -1);
        actBadTimeout.Should().Throw<ArgumentOutOfRangeException>();

        await using (var zeroKaHandle = new OracleDistributedLockHandle(
            new FakeDbConnection(), "H_ZERO", "or:zero-ka", NullLogger.Instance, keepaliveCadence: TimeSpan.Zero))
        {
            var kaTask = typeof(OracleDistributedLockHandle)
                .GetField("_keepaliveTask", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(zeroKaHandle);
            kaTask.Should().BeNull();
        }

        // 1. Live keepalive + release code 0 Debug log
        var liveConn = new FakeDbConnection();
        var pingStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowPingFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        FakeDbCommand? pingCmd = null;
        liveConn.ExecuteScalarAsyncHandler = async (cmd, _) =>
        {
            if (cmd.CommandText == "SELECT 1 FROM DUAL")
            {
                pingCmd = cmd;
                pingStarted.TrySetResult();
                await allowPingFinish.Task;
                return 1;
            }
            return 1;
        };
        liveConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["Result"].Value = 0;
            return Task.FromResult(1);
        };

        var dbgLogger = new RecordingLogger<OracleDistributedLockHandle>(debugEnabled: true);
        using (var m = new MetricsRecorder())
        {
            var h = new OracleDistributedLockHandle(liveConn, "H_LIVE", "or:live", dbgLogger, TimeSpan.FromMilliseconds(15), 22);
            await pingStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            pingCmd!.CommandTimeout.Should().Be(22);

            var disposeTask = h.DisposeAsync().AsTask();
            await Task.Delay(50);
            disposeTask.IsCompleted.Should().BeFalse();
            allowPingFinish.TrySetResult();
            await disposeTask.WaitAsync(TimeSpan.FromMilliseconds(600));
            h.HandleLostToken.IsCancellationRequested.Should().BeFalse();

            var disposalCts = (CancellationTokenSource)typeof(OracleDistributedLockHandle)
                .GetField("_disposalCts", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(h)!;
            Action actAccessDisposed = () => _ = disposalCts.Token;
            actAccessDisposed.Should().Throw<ObjectDisposedException>();

            var relCmd = liveConn.CommandsCreated.Find(c => c.CommandText.Contains("DBMS_LOCK.RELEASE", StringComparison.Ordinal));
            relCmd!.CommandTimeout.Should().Be(22);
            relCmd.Parameters["LockHandle"].Value.Should().Be("H_LIVE");
            dbgLogger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("or:live", StringComparison.Ordinal));
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("provider") == "oracle");
        }

        // 2. Closed connection keepalive
        using (var m = new MetricsRecorder())
        {
            var closedConn = new FakeDbConnection();
            closedConn.Close();
            var warnLogger = new RecordingLogger<OracleDistributedLockHandle>(debugEnabled: false);
            var lostTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var h = new OracleDistributedLockHandle(closedConn, "H_CL", "or:closed", warnLogger, TimeSpan.FromMilliseconds(15), 10);
            using var reg = h.HandleLostToken.Register(() => lostTcs.TrySetResult());
            await lostTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            await Task.Delay(60);
            await h.DisposeAsync();
            warnLogger.Entries.Should().ContainSingle(e => e.Level == LogLevel.Warning && e.Message.Contains("no longer open", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "oracle");
        }

        // 3. Keepalive exception + release exception
        using (var m = new MetricsRecorder())
        {
            var errConn = new FakeDbConnection();
            var kaCalls = 0;
            var kaTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            errConn.ExecuteScalarAsyncHandler = (cmd, _) =>
            {
                if (cmd.CommandText == "SELECT 1 FROM DUAL")
                {
                    Interlocked.Increment(ref kaCalls);
                    kaTcs.TrySetResult();
                    throw new InvalidOperationException("ka fail");
                }
                return Task.FromResult<object?>(1);
            };
            errConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("rel fail");
            var errLogger = new RecordingLogger<OracleDistributedLockHandle>(debugEnabled: false);
            var h = new OracleDistributedLockHandle(errConn, "H_ERR", "or:errka", errLogger, TimeSpan.FromMilliseconds(15), 10);
            await kaTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            await Task.Delay(60);
            kaCalls.Should().Be(1);
            await h.DisposeAsync();
            errLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("keepalive failed", StringComparison.Ordinal));
            errLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("Error releasing Oracle lock", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "oracle");
        }

        // 4. Release return codes 3, 5, 4 warning + null/DBNull Result produces NO warning
        foreach (var nilRes in new object?[] { null, DBNull.Value })
        {
            var nilConn = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["Result"].Value = nilRes; return Task.FromResult(1); } };
            var nilLog = new RecordingLogger<OracleDistributedLockHandle>();
            await new OracleDistributedLockHandle(nilConn, "H_NIL", "or:nil", nilLog).DisposeAsync();
            nilLog.Entries.Should().NotContain(e => e.Level == LogLevel.Warning);
        }

        foreach (var rc in new[] { 3, 4, 5 })
        {
            var rcConn = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["Result"].Value = rc; return Task.FromResult(1); } };
            var rcLog = new RecordingLogger<OracleDistributedLockHandle>();
            await new OracleDistributedLockHandle(rcConn, "H_RC", $"or:rc-{rc}", rcLog).DisposeAsync();
            rcLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains($"or:rc-{rc}", StringComparison.Ordinal));
        }

        // 5. Late keepalive error after dispose + OCE during dispose
        var lateConn = new FakeDbConnection();
        var lateStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lateGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lateConn.ExecuteScalarAsyncHandler = async (_, _) =>
        {
            lateStarted.TrySetResult();
            await lateGate.Task;
            throw new InvalidOperationException("late");
        };
        var lateHandle = new OracleDistributedLockHandle(lateConn, "H_LATE", "or:late", NullLogger.Instance, TimeSpan.FromMilliseconds(15), 10);
        await lateStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        var lateDispose = lateHandle.DisposeAsync().AsTask();
        await Task.Delay(30);
        lateGate.TrySetResult();
        await lateDispose.WaitAsync(TimeSpan.FromMilliseconds(600));
        lateHandle.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        var oceConn = new FakeDbConnection();
        var oceStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var oceGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        oceConn.ExecuteScalarAsyncHandler = async (_, _) =>
        {
            oceStarted.TrySetResult();
            await oceGate.Task;
            throw new OperationCanceledException();
        };
        var oceHandle = new OracleDistributedLockHandle(oceConn, "H_OCE", "or:oce", NullLogger.Instance, TimeSpan.FromMilliseconds(15), 10);
        await oceStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        var oceDispose = oceHandle.DisposeAsync().AsTask();
        await Task.Delay(30);
        oceGate.TrySetResult();
        await oceDispose.WaitAsync(TimeSpan.FromMilliseconds(600));
        oceHandle.HandleLostToken.IsCancellationRequested.Should().BeFalse();
    }

    [Fact]
    public async Task OracleTransactionLockExtensions_AllPathsAndSyncConnection_CoverLogsMetricsAndSql()
    {
        var logger = new RecordingLogger<OracleDistributedLockProvider>();
        var dbConn = new FakeDbConnection();
        var dbTx = new FakeDbTransaction(dbConn);

        // Guard checks directly on IDbTransaction interface with OutStatus=1 (so logger.LogInformation wouldn't mask missing ThrowIfNull)
        dbConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 1; return Task.FromResult(1); };
        await FluentActions.Awaiting(() => ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("or:tx-nulllog1", null!))
            .Should().ThrowAsync<ArgumentNullException>().WithParameterName("logger");
        await FluentActions.Awaiting(() => ((IDbTransaction)dbTx).AcquireInTransactionAsync("or:tx-nulllog2", null!))
            .Should().ThrowAsync<ArgumentNullException>().WithParameterName("logger");

        using (var preCts = new CancellationTokenSource())
        {
            await preCts.CancelAsync();
            using var pm1 = new MetricsRecorder();
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("or:tx-pre1", logger, preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            pm1.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);

            using var pm2 = new MetricsRecorder();
            (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("or:tx-pre2", logger, preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            pm2.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        // Success (0 and 4)
        foreach (var okCode in new[] { 0, 4 })
        {
            using var m = new MetricsRecorder();
            dbConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = okCode; return Task.FromResult(1); };
            var res = await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync($"or:tx-ok-{okCode}", logger);
            res.IsSuccess.Should().BeTrue();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains($"or:tx-ok-{okCode}", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await res.Value.DisposeAsync();
            await res.Value.DisposeAsync();
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction);
        }

        // Held (1), Deadlock (2), Invalid (3, 5)
        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 1; return Task.FromResult(1); };
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("or:tx-held", logger)).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 2; return Task.FromResult(1); };
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("or:tx-dl1", logger)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 2; return Task.FromResult(1); };
            (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("or:tx-dl2", logger)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 1; return Task.FromResult(1); };
            (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("or:tx-to", logger)).Error.Should().Be(DistributedLockErrors.Timeout);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 0; return Task.FromResult(1); };
            var blk = await ((IDbTransaction)dbTx).AcquireInTransactionAsync("or:tx-blk-ok", logger);
            blk.IsSuccess.Should().BeTrue();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("or:tx-blk-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await blk.Value.DisposeAsync();
        }

        // Mid-cancel with separate CTS
        using (var m = new MetricsRecorder())
        {
            using var midCts1 = new CancellationTokenSource();
            dbConn.ExecuteNonQueryAsyncHandler = (_, _) => { midCts1.Cancel(); throw new OperationCanceledException(midCts1.Token); };
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("or:tx-mid1", logger, midCts1.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts2 = new CancellationTokenSource();
            dbConn.ExecuteNonQueryAsyncHandler = (_, _) => { midCts2.Cancel(); throw new OperationCanceledException(midCts2.Token); };
            (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("or:tx-mid2", logger, midCts2.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        // Sync IDbTransaction + DbTransaction overloads
        var syncConn = new FakeSyncConnection { State = ConnectionState.Open };
        syncConn.ExecuteNonQueryHandler = cmd => { ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 0; return 1; };
        var syncTx = syncConn.BeginTransaction();
        var sTry = await syncTx.TryAcquireInTransactionAsync("or:sync-tx1", logger);
        sTry.IsSuccess.Should().BeTrue();
        syncConn.CommandsCreated[^1].CommandTimeout.Should().BeGreaterThanOrEqualTo(30);
        await sTry.Value.DisposeAsync();

        var sAcq = await syncTx.AcquireInTransactionAsync("or:sync-tx2", logger);
        sAcq.IsSuccess.Should().BeTrue();
        syncConn.CommandsCreated[^1].CommandTimeout.Should().Be(32782);
        await sAcq.Value.DisposeAsync();

        dbConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["OutStatus"].Value = 0; return Task.FromResult(1); };
        await (await dbTx.TryAcquireInTransactionAsync("or:dbtx-1", logger)).Value.DisposeAsync();
        await (await dbTx.AcquireInTransactionAsync("or:dbtx-2", logger)).Value.DisposeAsync();
    }

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        private readonly bool _debugEnabled;
        public RecordingLogger(bool debugEnabled = true) => _debugEnabled = debugEnabled;
        public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.Debug || _debugEnabled;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Enqueue((logLevel, formatter(state, exception)));
    }

    private sealed class MetricsRecorder : IDisposable
    {
        private readonly MeterListener _listener = new();
        public ConcurrentBag<(string Name, Dictionary<string, object?> Tags)> Longs { get; } = new();
        public ConcurrentBag<(string Name, Dictionary<string, object?> Tags)> Doubles { get; } = new();

        public MetricsRecorder()
        {
            _listener.InstrumentPublished = (inst, l) =>
            {
                if (inst.Meter.Name == DistributedLockMetrics.MeterName) l.EnableMeasurementEvents(inst);
            };
            _listener.SetMeasurementEventCallback<long>((inst, _, tags, _) =>
            {
                var d = new Dictionary<string, object?>();
                foreach (var t in tags) d[t.Key] = t.Value;
                Longs.Add((inst.Name, d));
            });
            _listener.SetMeasurementEventCallback<double>((inst, _, tags, _) =>
            {
                var d = new Dictionary<string, object?>();
                foreach (var t in tags) d[t.Key] = t.Value;
                Doubles.Add((inst.Name, d));
            });
            _listener.Start();
        }

        public void Dispose() => _listener.Dispose();
    }
}
