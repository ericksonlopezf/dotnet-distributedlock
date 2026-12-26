// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.PostgreSql;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace EricksonLopez.DistributedLock.PostgreSql.Tests;

public sealed class PostgresMutationKillingTests
{
    [Fact]
    public async Task PostgresLockOptions_AndExtensions_ValidateAllBoundaries()
    {
        var ok = new PostgresLockOptions
        {
            KeepaliveCadence = TimeSpan.Zero,
            InitialPollingInterval = TimeSpan.FromTicks(1),
            MaxPollingInterval = TimeSpan.FromTicks(1),
            JitterRatio = 0.0,
            CommandTimeoutSeconds = 0
        };
        ok.Validate();
        ok.JitterRatio = 1.0;
        ok.Validate();

        var defaults = new PostgresLockOptions();
        defaults.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(30));
        defaults.InitialPollingInterval.Should().Be(TimeSpan.FromMilliseconds(25));
        defaults.MaxPollingInterval.Should().Be(TimeSpan.FromMilliseconds(250));
        defaults.JitterRatio.Should().Be(0.25);
        defaults.CommandTimeoutSeconds.Should().BeNull();

        Action actZeroInit = () => new PostgresLockOptions { InitialPollingInterval = TimeSpan.Zero }.Validate();
        actZeroInit.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("InitialPollingInterval");

        Action actSmallMax = () => new PostgresLockOptions { InitialPollingInterval = TimeSpan.FromMilliseconds(10), MaxPollingInterval = TimeSpan.FromMilliseconds(9) }.Validate();
        actSmallMax.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("MaxPollingInterval").WithMessage("*greater than or equal to InitialPollingInterval*");

        foreach (var badJitter in new[] { double.NaN, -0.01, 1.01 })
        {
            Action actJitter = () => new PostgresLockOptions { JitterRatio = badJitter }.Validate();
            actJitter.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("JitterRatio").WithMessage("*between 0.0 and 1.0*");
        }

        Action actNegCmd = () => new PostgresLockOptions { CommandTimeoutSeconds = -1 }.Validate();
        actNegCmd.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("CommandTimeoutSeconds");

        // Constructors invoke _options.Validate()
        var txConn = new FakeDbConnection();
        var tx = new FakeDbTransaction(txConn);
        Action actCtorTx = () => _ = new PostgresDistributedLockProvider(tx, NullLogger<PostgresDistributedLockProvider>.Instance, new PostgresLockOptions { CommandTimeoutSeconds = -1 });
        actCtorTx.Should().Throw<ArgumentOutOfRangeException>();

        Action actCtorFac = () => _ = new PostgresDistributedLockProvider(() => new FakeDbConnection(), NullLogger<PostgresDistributedLockProvider>.Instance, new PostgresLockOptions { CommandTimeoutSeconds = -1 });
        actCtorFac.Should().Throw<ArgumentOutOfRangeException>();

        // Extensions DbConnection & IDbConnection overloads (with/without configure, IOptions resolution, non-DbConnection error)
        var s1Conn = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(true) };
        var s1 = new ServiceCollection();
        s1.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        s1.Configure<PostgresLockOptions>(o => o.CommandTimeoutSeconds = 11);
        s1.AddPostgresDistributedLock(_ => s1Conn);
        using (var sp1 = s1.BuildServiceProvider())
        {
            var p1 = sp1.GetRequiredService<IDistributedLockProvider>();
            p1.Should().BeOfType<PostgresDistributedLockProvider>();
            await (await p1.TryAcquireHandleAsync("pg:ext-1")).Value.DisposeAsync();
            s1Conn.CommandsCreated[0].CommandTimeout.Should().Be(11);
        }

        var s2Conn = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(true) };
        var s2 = new ServiceCollection();
        s2.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        s2.AddPostgresDistributedLock((Func<IServiceProvider, IDbConnection>)(_ => s2Conn), o => o.CommandTimeoutSeconds = 12);
        using (var sp2 = s2.BuildServiceProvider())
        {
            var p2 = sp2.GetRequiredService<IDistributedLockProvider>();
            p2.Should().BeOfType<PostgresDistributedLockProvider>();
            await (await p2.TryAcquireHandleAsync("pg:ext-2")).Value.DisposeAsync();
            s2Conn.CommandsCreated[0].CommandTimeout.Should().Be(12);
        }

        var s3 = new ServiceCollection();
        s3.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        Action actBadIdbOpt = () => s3.AddPostgresDistributedLock((Func<IServiceProvider, IDbConnection>)(_ => new FakeDbConnection()), o => o.CommandTimeoutSeconds = -1);
        actBadIdbOpt.Should().Throw<ArgumentOutOfRangeException>();
        s3.AddPostgresDistributedLock((Func<IServiceProvider, IDbConnection>)(_ => new FakeSyncConnection()));
        using var sp3 = s3.BuildServiceProvider();
        var badFacProv = sp3.GetRequiredService<IDistributedLockProvider>();
        Action actNonDb = () => badFacProv.TryAcquireHandleAsync("pg:ext-sync").GetAwaiter().GetResult();
        actNonDb.Should().Throw<InvalidOperationException>().WithMessage("*DbConnection*");
    }

    [Fact]
    public async Task PostgresDistributedLockProvider_AllAcquisitionPathsMetricsLogsDeadlocksAndSync_CoverAllBranches()
    {
        var logger = new RecordingLogger<PostgresDistributedLockProvider>(debugEnabled: true);

        // 0. Argument ordering in TryAcquireHandleAsync(timeout)
        {
            var p = new PostgresDistributedLockProvider(() => new FakeDbConnection(), logger);
            await FluentActions.Awaiting(() => p.TryAcquireHandleAsync("", TimeSpan.FromSeconds(-2)))
                .Should().ThrowAsync<ArgumentException>().WithParameterName("resourceId");
            await FluentActions.Awaiting(() => p.TryAcquireHandleAsync("pg:bad-to", TimeSpan.FromSeconds(-2)))
                .Should().ThrowAsync<ArgumentOutOfRangeException>().WithParameterName("timeout");
        }

        // 1. Pre-canceled (session + transaction, timeout + blocking)
        using (var preCts = new CancellationTokenSource())
        {
            await preCts.CancelAsync();

            using (var m = new MetricsRecorder())
            {
                var c = new FakeDbConnection
                {
                    ExecuteScalarAsyncHandler = (_, ct) => throw new OperationCanceledException(ct),
                    ExecuteNonQueryAsyncHandler = (_, ct) => throw new OperationCanceledException(ct)
                };
                var p = new PostgresDistributedLockProvider(() => c, logger);
                (await p.TryAcquireHandleAsync("pg:pre1", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                (await p.TryAcquireHandleAsync("pg:pre2", TimeSpan.FromSeconds(1), preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                (await p.AcquireHandleAsync("pg:pre3", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Count(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled).Should().Be(3);
            }

            using (var m = new MetricsRecorder())
            {
                var c = new FakeDbConnection
                {
                    ExecuteScalarAsyncHandler = (_, ct) => throw new OperationCanceledException(ct),
                    ExecuteNonQueryAsyncHandler = (_, ct) => throw new OperationCanceledException(ct)
                };
                var tx = new FakeDbTransaction(c);
                var p = new PostgresDistributedLockProvider(tx, logger);
                (await p.TryAcquireHandleAsync("pg:pre-t1", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                (await p.TryAcquireHandleAsync("pg:pre-t2", TimeSpan.FromSeconds(1), preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                (await p.AcquireHandleAsync("pg:pre-t3", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Count(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled).Should().Be(3);
            }
        }

        // 2. Deadlock variants + non-deadlock error on TryAcquireHandleAsync (session & tx)
        var deadlockExceptions = new Exception[]
        {
            new FakeSqlStateDbException("40P01"),
            CreateDataSqlStateException(),
            new InvalidOperationException("SQLSTATE 40P01 encountered"),
            new InvalidOperationException("PostgreSQL deadlock detected on advisory lock")
        };

        foreach (var dlEx in deadlockExceptions)
        {
            using var ms = new MetricsRecorder();
            var cs = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw dlEx };
            var ps = new PostgresDistributedLockProvider(() => cs, logger);
            (await ps.TryAcquireHandleAsync("pg:dl-s")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("pg:dl-s", StringComparison.Ordinal));
            ms.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            var errConn = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw new InvalidOperationException("session-boom") };
            var errProv = new PostgresDistributedLockProvider(() => errConn, logger);
            await FluentActions.Awaiting(() => errProv.TryAcquireHandleAsync("pg:s-err")).Should().ThrowAsync<InvalidOperationException>();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("pg:s-err", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        {
            var txConn = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw deadlockExceptions[0] };
            var tx = new FakeDbTransaction(txConn);
            var pt = new PostgresDistributedLockProvider(tx, logger);
            using (var m = new MetricsRecorder())
            {
                (await pt.TryAcquireHandleAsync("pg:dl-t1")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
                logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("pg:dl-t1", StringComparison.Ordinal));
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
            }
            using (var m = new MetricsRecorder())
            {
                (await pt.TryAcquireHandleAsync("pg:dl-t2", TimeSpan.FromMilliseconds(50))).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
                logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("pg:dl-t2", StringComparison.Ordinal));
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
            }
            using (var m = new MetricsRecorder())
            {
                txConn.ExecuteNonQueryAsyncHandler = (_, _) => throw deadlockExceptions[0];
                (await pt.AcquireHandleAsync("pg:dl-t3")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
                logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("pg:dl-t3", StringComparison.Ordinal));
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
            }

            txConn.ExecuteScalarAsyncHandler = (_, _) => throw new InvalidOperationException("tx-try-err");
            txConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("tx-blk-err");
            using (var m = new MetricsRecorder())
            {
                await FluentActions.Awaiting(() => pt.TryAcquireHandleAsync("pg:t-err")).Should().ThrowAsync<InvalidOperationException>();
                logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("pg:t-err", StringComparison.Ordinal));
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
            }
            await FluentActions.Awaiting(() => pt.TryAcquireHandleAsync("pg:t-poll-err", TimeSpan.FromMilliseconds(50))).Should().ThrowAsync<InvalidOperationException>();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("pg:t-poll-err", StringComparison.Ordinal));

            using (var m = new MetricsRecorder())
            {
                await FluentActions.Awaiting(() => pt.AcquireHandleAsync("pg:t-blk-err")).Should().ThrowAsync<InvalidOperationException>();
                logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("pg:t-blk-err", StringComparison.Ordinal));
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
            }
        }

        // 3. Session & Transaction TryAcquireHandleAsync & polling (success, held, deadlineCts, backoff, TimeSpan.Zero, TimeSpan.MaxValue)
        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(true) };
            var p = new PostgresDistributedLockProvider(() => c, logger, new PostgresLockOptions { CommandTimeoutSeconds = 17, KeepaliveCadence = TimeSpan.Zero });
            var r = await p.TryAcquireHandleAsync("pg:s-ok");
            r.IsSuccess.Should().BeTrue();
            c.DisposeAsyncCallCount.Should().Be(0);
            c.CommandsCreated[^1].CommandTimeout.Should().Be(17);
            c.CommandsCreated[^1].Parameters["@LockId"].Value.Should().Be(PostgresDistributedLockProvider.GenerateLockId("pg:s-ok"));
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("pg:s-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
            c.DisposeAsyncCallCount.Should().Be(1);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(false) };
            var p = new PostgresDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("pg:s-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            c.DisposeAsyncCallCount.Should().Be(1);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);

            // TimeSpan.Zero returns Timeout (not Canceled), even when query yields
            (await p.TryAcquireHandleAsync("pg:s-zero", TimeSpan.Zero)).Error.Should().Be(DistributedLockErrors.Timeout);
            var yieldProv = new PostgresDistributedLockProvider(
                () => new FakeDbConnection
                {
                    ExecuteScalarAsyncHandler = async (_, ct) => { await Task.Delay(15, ct); return false; }
                },
                logger);
            (await yieldProv.TryAcquireHandleAsync("pg:s-zero-yield", TimeSpan.Zero)).Error.Should().Be(DistributedLockErrors.Timeout);

            // TimeSpan.MaxValue (> int.MaxValue ms) with CancellationToken does not throw ArgumentOutOfRangeException from CancelAfter
            using var maxCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(25));
            (await p.TryAcquireHandleAsync("pg:s-max", TimeSpan.MaxValue, maxCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
        }

        // deadlineCts.CancelAfter cancels hanging query in session TryAcquireHandleAsync + records timeout metrics + mid-cancel OCE, deadlock, error
        using (var m = new MetricsRecorder())
        {
            var hangProv = new PostgresDistributedLockProvider(
                () => new FakeDbConnection
                {
                    ExecuteScalarAsyncHandler = async (_, ct) => { await Task.Delay(Timeout.InfiniteTimeSpan, ct); return false; }
                },
                logger);
            (await hangProv.TryAcquireHandleAsync("pg:s-deadline", TimeSpan.FromMilliseconds(35))).Error.Should().Be(DistributedLockErrors.Timeout);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
        }

        using (var m = new MetricsRecorder())
        {
            using var sPollOceCts = new CancellationTokenSource();
            var oceProv = new PostgresDistributedLockProvider(() => new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => { sPollOceCts.Cancel(); throw new OperationCanceledException(sPollOceCts.Token); } }, logger);
            (await oceProv.TryAcquireHandleAsync("pg:s-poll-oce", TimeSpan.FromSeconds(1), sPollOceCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);

            var dlPollProv = new PostgresDistributedLockProvider(() => new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw deadlockExceptions[0] }, logger);
            (await dlPollProv.TryAcquireHandleAsync("pg:s-poll-dl", TimeSpan.FromSeconds(1))).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("pg:s-poll-dl", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);

            var errPollProv = new PostgresDistributedLockProvider(() => new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw new InvalidOperationException("s-poll-boom") }, logger);
            await FluentActions.Awaiting(() => errPollProv.TryAcquireHandleAsync("pg:s-poll-err", TimeSpan.FromSeconds(1))).Should().ThrowAsync<InvalidOperationException>();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("pg:s-poll-err", StringComparison.Ordinal));
        }

        // Session backoff growth (*2.0) and MaxPollingInterval cap (Math.Min) + metrics
        using (var m = new MetricsRecorder())
        {
            var calls = 0;
            var p = new PostgresDistributedLockProvider(
                () => new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(Interlocked.Increment(ref calls) >= 7) },
                logger,
                new PostgresLockOptions { InitialPollingInterval = TimeSpan.FromMilliseconds(20), MaxPollingInterval = TimeSpan.FromMilliseconds(30), JitterRatio = 0.0, KeepaliveCadence = TimeSpan.Zero });
            var sw = Stopwatch.StartNew();
            var r = await p.TryAcquireHandleAsync("pg:s-backoff", TimeSpan.FromMilliseconds(900));
            sw.Stop();
            r.IsSuccess.Should().BeTrue();
            calls.Should().Be(7);
            sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(90);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("pg:s-backoff", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
        }

        // CalculateJitteredDelay non-zero jitter minimum 1ms
        {
            var calls = 0;
            var p = new PostgresDistributedLockProvider(
                () => new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(Interlocked.Increment(ref calls) >= 4) },
                logger,
                new PostgresLockOptions { InitialPollingInterval = TimeSpan.FromMilliseconds(30), MaxPollingInterval = TimeSpan.FromMilliseconds(30), JitterRatio = 0.25, KeepaliveCadence = TimeSpan.Zero });
            var sw = Stopwatch.StartNew();
            var r = await p.TryAcquireHandleAsync("pg:s-jitter", TimeSpan.FromSeconds(1));
            sw.Stop();
            r.IsSuccess.Should().BeTrue();
            sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(30);
            await r.Value.DisposeAsync();
        }

        // Transaction TryAcquireHandleAsync(no timeout) + TryAcquireHandleAsync(timeout) success, held, polling backoff, timeout, mid-cancel, deadlineCts
        {
            var txConn = new FakeDbConnection();
            var tx = new FakeDbTransaction(txConn);
            var pt = new PostgresDistributedLockProvider(tx, logger, new PostgresLockOptions { InitialPollingInterval = TimeSpan.FromMilliseconds(20), MaxPollingInterval = TimeSpan.FromMilliseconds(30), JitterRatio = 0.0, CommandTimeoutSeconds = 19 });

            using (var m = new MetricsRecorder())
            {
                txConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(true);
                var ok = await pt.TryAcquireHandleAsync("pg:t-ok");
                ok.IsSuccess.Should().BeTrue();
                txConn.CommandsCreated[^1].Parameters["@LockId"].Value.Should().Be(PostgresDistributedLockProvider.GenerateLockId("pg:t-ok"));
                txConn.CommandsCreated[^1].CommandTimeout.Should().Be(19);
                logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("pg:t-ok", StringComparison.Ordinal));
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
                m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
                await ok.Value.DisposeAsync();
            }

            using (var m = new MetricsRecorder())
            {
                txConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(false);
                (await pt.TryAcquireHandleAsync("pg:t-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
                logger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("pg:t-held", StringComparison.Ordinal));
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
                m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            }

            using (var m = new MetricsRecorder())
            {
                var calls = 0;
                txConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(Interlocked.Increment(ref calls) >= 7);
                var sw = Stopwatch.StartNew();
                var ok = await pt.TryAcquireHandleAsync("pg:t-poll-ok", TimeSpan.FromMilliseconds(900));
                sw.Stop();
                ok.IsSuccess.Should().BeTrue();
                calls.Should().Be(7);
                sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(90);
                logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("pg:t-poll-ok", StringComparison.Ordinal));
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
                m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
                await ok.Value.DisposeAsync();
            }

            using (var m = new MetricsRecorder())
            {
                txConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(false);
                (await pt.TryAcquireHandleAsync("pg:t-poll-to", TimeSpan.FromMilliseconds(35))).Error.Should().Be(DistributedLockErrors.Timeout);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
                m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            }

            using (var m = new MetricsRecorder())
            {
                using var txMidCts = new CancellationTokenSource();
                txConn.ExecuteScalarAsyncHandler = (_, _) => { txMidCts.Cancel(); return Task.FromResult<object?>(false); };
                (await pt.TryAcquireHandleAsync("pg:t-poll-mid", TimeSpan.FromSeconds(1), txMidCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                using var txOceCts = new CancellationTokenSource();
                txConn.ExecuteScalarAsyncHandler = (_, _) => { txOceCts.Cancel(); throw new OperationCanceledException(txOceCts.Token); };
                (await pt.TryAcquireHandleAsync("pg:t-poll-oce", TimeSpan.FromSeconds(1), txOceCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            txConn.ExecuteScalarAsyncHandler = async (_, ct) => { await Task.Delay(Timeout.InfiniteTimeSpan, ct); return false; };
            (await pt.TryAcquireHandleAsync("pg:t-deadline", TimeSpan.FromMilliseconds(35))).Error.Should().Be(DistributedLockErrors.Timeout);
        }

        // 4. Sync IDbConnection transaction (FakeSyncCommand + SyncConnWithDbCommand) & committed tx guard
        {
            var syncConn = new FakeSyncConnection();
            var syncTx = syncConn.BeginTransaction();
            var pSync = new PostgresDistributedLockProvider(syncTx, logger, new PostgresLockOptions { CommandTimeoutSeconds = 13, InitialPollingInterval = TimeSpan.FromMilliseconds(5) });

            var rOk = await pSync.TryAcquireHandleAsync("pg:sync-tx-ok");
            rOk.IsSuccess.Should().BeTrue();
            syncConn.CommandsCreated[^1].CommandTimeout.Should().Be(13);
            ((IDataParameter)syncConn.CommandsCreated[^1].Parameters["@LockId"]).Value.Should().Be(PostgresDistributedLockProvider.GenerateLockId("pg:sync-tx-ok"));
            await rOk.Value.DisposeAsync();

            var rBlk = await pSync.AcquireHandleAsync("pg:sync-tx-blk");
            rBlk.IsSuccess.Should().BeTrue();
            syncConn.CommandsCreated[^1].CommandTimeout.Should().Be(13);
            ((IDataParameter)syncConn.CommandsCreated[^1].Parameters["@LockId"]).Value.Should().Be(PostgresDistributedLockProvider.GenerateLockId("pg:sync-tx-blk"));
            await rBlk.Value.DisposeAsync();

            using var syncMidCts = new CancellationTokenSource();
            syncConn.ExecuteScalarHandler = _ => { syncMidCts.Cancel(); return false; };
            (await pSync.TryAcquireHandleAsync("pg:sync-tx-mid", TimeSpan.FromSeconds(1), syncMidCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

            // SyncConnWithDbCommand covers syncCmd is DbCommand branch in ExecuteTryAdvisoryLockAsync & ExecuteBlockingAdvisoryLockAsync
            var hybridConn = new SyncConnWithDbCommand();
            var hybridTx = hybridConn.BeginTransaction();
            var pHybrid = new PostgresDistributedLockProvider(hybridTx, logger);
            await (await pHybrid.TryAcquireHandleAsync("pg:hybrid-try")).Value.DisposeAsync();
            await (await pHybrid.AcquireHandleAsync("pg:hybrid-blk")).Value.DisposeAsync();
            hybridConn.NonQueryAsyncCount.Should().Be(1);

            syncTx.Commit();
            await FluentActions.Awaiting(() => pSync.TryAcquireHandleAsync("pg:sync-tx-committed"))
                .Should().ThrowAsync<InvalidOperationException>().WithMessage("*Pass an active IDbTransaction*");
            await FluentActions.Awaiting(() => pSync.TryAcquireHandleAsync("pg:sync-tx-committed-to", TimeSpan.FromMilliseconds(50)))
                .Should().ThrowAsync<InvalidOperationException>().WithMessage("*Pass an active IDbTransaction*");
            await FluentActions.Awaiting(() => pSync.AcquireHandleAsync("pg:sync-tx-committed-blk"))
                .Should().ThrowAsync<InvalidOperationException>().WithMessage("*Pass an active IDbTransaction*");
        }

        // 5. Blocking AcquireHandleAsync (session & tx): success, cancel, non-OCE cancel, deadlock, error
        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection();
            var p = new PostgresDistributedLockProvider(() => c, logger, new PostgresLockOptions { KeepaliveCadence = TimeSpan.Zero });
            var r = await p.AcquireHandleAsync("pg:b-s-ok", Timeout.InfiniteTimeSpan);
            r.IsSuccess.Should().BeTrue();
            c.DisposeAsyncCallCount.Should().Be(0);
            c.CommandsCreated[^1].CommandTimeout.Should().Be(0);
            c.CommandsCreated[^1].Parameters["@LockId"].Value.Should().Be(PostgresDistributedLockProvider.GenerateLockId("pg:b-s-ok"));
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("pg:b-s-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
            c.DisposeAsyncCallCount.Should().Be(1);
        }

        using (var m = new MetricsRecorder())
        {
            using var bOceCts = new CancellationTokenSource();
            var p = new PostgresDistributedLockProvider(() => new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (_, _) => { bOceCts.Cancel(); throw new OperationCanceledException(bOceCts.Token); }
            }, logger);
            (await p.AcquireHandleAsync("pg:b-s-oce", bOceCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            using var bWrappedCts = new CancellationTokenSource();
            var p = new PostgresDistributedLockProvider(() => new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (_, _) => { bWrappedCts.Cancel(); throw new InvalidOperationException("wrapped cancel"); }
            }, logger);
            (await p.AcquireHandleAsync("pg:b-s-wrap", bWrappedCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            var p = new PostgresDistributedLockProvider(() => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => throw deadlockExceptions[0] }, logger);
            (await p.AcquireHandleAsync("pg:b-s-dl")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("pg:b-s-dl", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            var p = new PostgresDistributedLockProvider(() => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("pg-bs-err") }, logger);
            await FluentActions.Awaiting(() => p.AcquireHandleAsync("pg:b-s-err")).Should().ThrowAsync<InvalidOperationException>().WithMessage("*pg-bs-err*");
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("pg:b-s-err", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        // Blocking AcquireHandleAsync transaction success, OCE cancel, wrapped cancel
        {
            var c = new FakeDbConnection();
            var tx = new FakeDbTransaction(c);
            var pt = new PostgresDistributedLockProvider(tx, logger);
            using (var m = new MetricsRecorder())
            {
                var r = await pt.AcquireHandleAsync("pg:b-t-ok");
                r.IsSuccess.Should().BeTrue();
                c.CommandsCreated[^1].Parameters["@LockId"].Value.Should().Be(PostgresDistributedLockProvider.GenerateLockId("pg:b-t-ok"));
                logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("pg:b-t-ok", StringComparison.Ordinal));
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
                m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
                await r.Value.DisposeAsync();
            }

            // IsEnabled(Information) == false skips LogInformation safely
            var quietLog = new RecordingLogger<PostgresDistributedLockProvider>(debugEnabled: false, infoEnabled: false);
            var ptQuiet = new PostgresDistributedLockProvider(tx, quietLog);
            await (await ptQuiet.AcquireHandleAsync("pg:b-t-quiet")).Value.DisposeAsync();
            quietLog.Entries.Should().BeEmpty();

            using (var m = new MetricsRecorder())
            {
                using var btOceCts = new CancellationTokenSource();
                c.ExecuteNonQueryAsyncHandler = (_, _) => { btOceCts.Cancel(); throw new OperationCanceledException(btOceCts.Token); };
                (await pt.AcquireHandleAsync("pg:b-t-oce", btOceCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                using var btWrapCts = new CancellationTokenSource();
                c.ExecuteNonQueryAsyncHandler = (_, _) => { btWrapCts.Cancel(); throw new InvalidOperationException("bt wrap"); };
                (await pt.AcquireHandleAsync("pg:b-t-wrap", btWrapCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }
        }
    }

    [Fact]
    public async Task PostgresAdvisoryLockHandle_KeepaliveResetAndDispose_CoverAllPaths()
    {
        // CommandTimeoutSeconds validation (0 allowed, -1 throws) & Zero keepalive does not allocate _keepaliveTask
        Action actNeg = () => _ = new PostgresAdvisoryLockHandle(new FakeDbConnection(), 1L, "pg:neg-to", NullLogger.Instance, TimeSpan.Zero, -1);
        actNeg.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("commandTimeoutSeconds").WithMessage("*negative*");

        await using (var zeroHandle = new PostgresAdvisoryLockHandle(new FakeDbConnection(), 1L, "pg:zero-ka", NullLogger.Instance, TimeSpan.Zero, 0))
        {
            typeof(PostgresAdvisoryLockHandle).GetField("_keepaliveTask", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(zeroHandle).Should().BeNull();
        }

        // Closed connection during keepalive logs warning, triggers HandleLostToken, records distributed_lock.lost
        using (var m = new MetricsRecorder())
        {
            var closedKaConn = new FakeDbConnection();
            var closedLog = new RecordingLogger<PostgresAdvisoryLockHandle>();
            var h = new PostgresAdvisoryLockHandle(closedKaConn, 3L, "pg:ka-closed", closedLog, TimeSpan.FromMilliseconds(15));
            closedKaConn.SetState(ConnectionState.Closed);
            var sw = Stopwatch.StartNew();
            while (!h.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 1000)
            {
                await Task.Delay(10);
            }
            h.HandleLostToken.IsCancellationRequested.Should().BeTrue();
            closedLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("pg:ka-closed", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "postgresql");
            await Task.Delay(35);
            closedKaConn.CommandsCreated.Should().BeEmpty();
            await h.DisposeAsync();
        }

        // Live keepalive sync + Debug log on unlock true + _disposalCts disposed + hold_duration
        var liveConn = new FakeDbConnection();
        var pingStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowPingFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        FakeDbCommand? pingCmd = null;
        liveConn.ExecuteScalarAsyncHandler = async (cmd, _) =>
        {
            if (cmd.CommandText == "SELECT 1;")
            {
                pingCmd = cmd;
                pingStarted.TrySetResult();
                await allowPingFinish.Task;
                return 1;
            }
            return true;
        };

        var dbgLogger = new RecordingLogger<PostgresAdvisoryLockHandle>(debugEnabled: true);
        using (var m = new MetricsRecorder())
        {
            var h = new PostgresAdvisoryLockHandle(liveConn, 42L, "pg:live", dbgLogger, TimeSpan.FromMilliseconds(15), 23);
            await pingStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            pingCmd!.CommandTimeout.Should().Be(23);

            var disposeTask = h.DisposeAsync().AsTask();
            await Task.Delay(50);
            disposeTask.IsCompleted.Should().BeFalse();
            allowPingFinish.TrySetResult();
            await disposeTask.WaitAsync(TimeSpan.FromMilliseconds(600));
            h.HandleLostToken.IsCancellationRequested.Should().BeFalse();

            var relCmd = liveConn.CommandsCreated.Find(c => c.CommandText.Contains("pg_advisory_unlock", StringComparison.Ordinal));
            relCmd!.CommandTimeout.Should().Be(23);
            relCmd.Parameters["@LockId"].Value.Should().Be(42L);
            dbgLogger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("pg:live", StringComparison.Ordinal));
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("provider") == "postgresql");

            var disposalCts = (CancellationTokenSource)typeof(PostgresAdvisoryLockHandle).GetField("_disposalCts", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(h)!;
            Action actDisposed = () => _ = disposalCts.Token;
            actDisposed.Should().Throw<ObjectDisposedException>();
        }

        // Release false warning + release throws triggers TryResetPoisonedSessionAsync (open + closed skips reset)
        {
            var falseConn = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(false) };
            var warnLog = new RecordingLogger<PostgresAdvisoryLockHandle>();
            await new PostgresAdvisoryLockHandle(falseConn, 7L, "pg:rel-false", warnLog).DisposeAsync();
            warnLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("pg:rel-false", StringComparison.Ordinal));

            var poisonConn = new FakeDbConnection
            {
                ExecuteScalarAsyncHandler = (_, _) => throw new InvalidOperationException("unlock failed")
            };
            var poisonLog = new RecordingLogger<PostgresAdvisoryLockHandle>();
            await new PostgresAdvisoryLockHandle(poisonConn, 8L, "pg:poison", poisonLog).DisposeAsync();
            var resetCmd = poisonConn.CommandsCreated.Find(c => c.CommandText == "SELECT pg_advisory_unlock_all();");
            resetCmd.Should().NotBeNull();
            resetCmd!.CommandTimeout.Should().Be(2);
            poisonLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("pg:poison", StringComparison.Ordinal));
            poisonConn.DisposeAsyncCallCount.Should().Be(1);

            FakeDbConnection closedResetConn = null!;
            closedResetConn = new FakeDbConnection
            {
                ExecuteScalarAsyncHandler = (_, _) =>
                {
                    closedResetConn.SetState(ConnectionState.Closed);
                    throw new InvalidOperationException("socket dropped");
                }
            };
            await new PostgresAdvisoryLockHandle(closedResetConn, 9L, "pg:poison-closed", poisonLog).DisposeAsync();
            closedResetConn.CommandsCreated.Should().NotContain(c => c.CommandText == "SELECT pg_advisory_unlock_all();");
        }

        // Keepalive exception + late keepalive error after dispose + OCE during dispose
        using (var m = new MetricsRecorder())
        {
            var errConn = new FakeDbConnection();
            var kaCalls = 0;
            var kaTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            errConn.ExecuteScalarAsyncHandler = (cmd, _) =>
            {
                if (cmd.CommandText == "SELECT 1;")
                {
                    Interlocked.Increment(ref kaCalls);
                    kaTcs.TrySetResult();
                    throw new InvalidOperationException("ka boom");
                }
                return Task.FromResult<object?>(true);
            };
            var errLog = new RecordingLogger<PostgresAdvisoryLockHandle>();
            var h = new PostgresAdvisoryLockHandle(errConn, 9L, "pg:ka-err", errLog, TimeSpan.FromMilliseconds(15), 10);
            await kaTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            await Task.Delay(60);
            kaCalls.Should().Be(1);
            await h.DisposeAsync();
            errLog.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("pg:ka-err", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "postgresql");
        }

        var lateConn = new FakeDbConnection();
        var lateStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lateGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lateConn.ExecuteScalarAsyncHandler = async (cmd, _) =>
        {
            if (cmd.CommandText == "SELECT 1;")
            {
                lateStarted.TrySetResult();
                await lateGate.Task;
                throw new InvalidOperationException("late");
            }
            return true;
        };
        var lateHandle = new PostgresAdvisoryLockHandle(lateConn, 10L, "pg:late", NullLogger.Instance, TimeSpan.FromMilliseconds(15), 10);
        await lateStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        var lateDispose = lateHandle.DisposeAsync().AsTask();
        await Task.Delay(30);
        lateGate.TrySetResult();
        await lateDispose.WaitAsync(TimeSpan.FromMilliseconds(600));
        lateHandle.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        var oceConn = new FakeDbConnection();
        var oceStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var oceGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        oceConn.ExecuteScalarAsyncHandler = async (cmd, _) =>
        {
            if (cmd.CommandText == "SELECT 1;")
            {
                oceStarted.TrySetResult();
                await oceGate.Task;
                throw new OperationCanceledException();
            }
            return true;
        };
        var oceHandle = new PostgresAdvisoryLockHandle(oceConn, 11L, "pg:oce", NullLogger.Instance, TimeSpan.FromMilliseconds(15), 10);
        await oceStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        var oceDispose = oceHandle.DisposeAsync().AsTask();
        await Task.Delay(30);
        oceGate.TrySetResult();
        await oceDispose.WaitAsync(TimeSpan.FromMilliseconds(600));
        oceHandle.HandleLostToken.IsCancellationRequested.Should().BeFalse();
    }

    [Fact]
    public async Task PostgresTransactionLockExtensions_AndAdvisoryTransactionLock_CoverAllPaths()
    {
        var logger = new RecordingLogger<PostgresDistributedLockProvider>(debugEnabled: true);
        var dbConn = new FakeDbConnection();
        var dbTx = new FakeDbTransaction(dbConn);

        // Parameter validation ordering & pre-canceled in extensions
        await FluentActions.Awaiting(() => ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("", null!))
            .Should().ThrowAsync<ArgumentException>().WithParameterName("resourceId");
        await FluentActions.Awaiting(() => ((IDbTransaction)dbTx).AcquireInTransactionAsync("", null!))
            .Should().ThrowAsync<ArgumentException>().WithParameterName("resourceId");
        var committedCheckTx = new FakeDbTransaction(dbConn);
        committedCheckTx.Commit();
        await FluentActions.Awaiting(() => ((IDbTransaction)committedCheckTx).TryAcquireInTransactionAsync("pg:ok", null!))
            .Should().ThrowAsync<ArgumentNullException>().WithParameterName("logger");
        await FluentActions.Awaiting(() => ((IDbTransaction)committedCheckTx).AcquireInTransactionAsync("pg:ok", null!))
            .Should().ThrowAsync<ArgumentNullException>().WithParameterName("logger");

        using (var preCts = new CancellationTokenSource())
        {
            await preCts.CancelAsync();
            using var m = new MetricsRecorder();
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("pg:tx-pre1", logger, preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("pg:tx-pre2", logger, preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Count(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled).Should().Be(2);
        }

        // PostgresTransactionLockExtensions TryAcquire & Acquire (acquired, held, deadlock, mid-cancel, sync + hybrid fallback)
        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(true);
            var r = await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("pg:tx-ok", logger);
            r.IsSuccess.Should().BeTrue();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("pg:tx-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(false);
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("pg:tx-held", logger)).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("pg:tx-held", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            dbConn.ExecuteScalarAsyncHandler = (_, _) => { midCts.Cancel(); throw new OperationCanceledException(midCts.Token); };
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("pg:tx-mid1", logger, midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteScalarAsyncHandler = (_, _) => throw new FakeSqlStateDbException("40P01");
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("pg:tx-dl1", logger)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("pg:tx-dl1", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteNonQueryAsyncHandler = (_, _) => Task.FromResult(0);
            var acq = await ((IDbTransaction)dbTx).AcquireInTransactionAsync("pg:tx-acq-ok", logger);
            acq.IsSuccess.Should().BeTrue();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("pg:tx-acq-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await acq.Value.DisposeAsync();
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts2 = new CancellationTokenSource();
            dbConn.ExecuteNonQueryAsyncHandler = (_, _) => { midCts2.Cancel(); throw new OperationCanceledException(midCts2.Token); };
            (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("pg:tx-mid2", logger, midCts2.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new FakeSqlStateDbException("40P01");
            (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("pg:tx-dl2", logger)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("pg:tx-dl2", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        // PostgresAdvisoryTransactionLock full coverage
        Action actBadKey = () => PostgresAdvisoryTransactionLock.ComputeLockKey(" ");
        actBadKey.Should().Throw<ArgumentException>();

        await FluentActions.Awaiting(() => PostgresAdvisoryTransactionLock.TryAcquireAsync(null!, dbTx, "pg:adv"))
            .Should().ThrowAsync<ArgumentNullException>().WithParameterName("connection");
        await FluentActions.Awaiting(() => PostgresAdvisoryTransactionLock.TryAcquireAsync(dbConn, null!, "pg:adv"))
            .Should().ThrowAsync<ArgumentNullException>().WithParameterName("transaction");
        await FluentActions.Awaiting(() => PostgresAdvisoryTransactionLock.TryAcquireAsync(dbConn, dbTx, ""))
            .Should().ThrowAsync<ArgumentException>().WithParameterName("resourceId");

        var otherConn = new FakeDbConnection();
        var otherTx = new FakeDbTransaction(otherConn);
        await FluentActions.Awaiting(() => PostgresAdvisoryTransactionLock.TryAcquireAsync(dbConn, otherTx, "pg:adv-mismatch"))
            .Should().ThrowAsync<InvalidOperationException>().WithMessage("*does not belong*");

        otherTx.Commit();
        await FluentActions.Awaiting(() => PostgresAdvisoryTransactionLock.TryAcquireAsync(otherConn, otherTx, ""))
            .Should().ThrowAsync<ArgumentException>().WithParameterName("resourceId");
        await FluentActions.Awaiting(() => PostgresAdvisoryTransactionLock.TryAcquireAsync(otherConn, otherTx, "pg:adv-committed"))
            .Should().ThrowAsync<InvalidOperationException>().WithMessage("*committed, rolled back, or disposed*");

        using (var advPre = new CancellationTokenSource())
        {
            await advPre.CancelAsync();
            using var m = new MetricsRecorder();
            (await PostgresAdvisoryTransactionLock.TryAcquireAsync(dbConn, dbTx, "pg:adv-pre", advPre.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(true);
            var trueRes = await PostgresAdvisoryTransactionLock.TryAcquireAsync(dbConn, dbTx, "pg:adv-true");
            trueRes.IsSuccess.Should().BeTrue();
            trueRes.Value.Should().BeTrue();
            dbConn.CommandsCreated[^1].Parameters["@LockId"].ParameterName.Should().Be("@LockId");
            dbConn.CommandsCreated[^1].Parameters["@LockId"].Value.Should().Be(PostgresAdvisoryTransactionLock.ComputeLockKey("pg:adv-true"));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(false);
            var falseRes = await PostgresAdvisoryTransactionLock.TryAcquireAsync(dbConn, dbTx, "pg:adv-false");
            falseRes.IsSuccess.Should().BeTrue();
            falseRes.Value.Should().BeFalse();
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteScalarAsyncHandler = (_, _) => throw new FakeSqlStateDbException("40P01");
            (await PostgresAdvisoryTransactionLock.TryAcquireAsync(dbConn, dbTx, "pg:adv-dl")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            using var advMidCts = new CancellationTokenSource();
            dbConn.ExecuteScalarAsyncHandler = (_, _) => { advMidCts.Cancel(); throw new OperationCanceledException(advMidCts.Token); };
            (await PostgresAdvisoryTransactionLock.TryAcquireAsync(dbConn, dbTx, "pg:adv-mid", advMidCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        dbConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(true);
        await (await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(dbTx, "pg:adv-handle", logger: null)).Value.DisposeAsync();
        await (await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(dbTx, "pg:adv-handle-log", logger)).Value.DisposeAsync();
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("pg:adv-handle-log", StringComparison.Ordinal));

        // Sync IDbTransaction + hybrid DbCommand overloads
        var syncConn = new FakeSyncConnection();
        var syncTx = syncConn.BeginTransaction();
        await (await syncTx.TryAcquireInTransactionAsync("pg:sync-tx-ext1", logger)).Value.DisposeAsync();
        await (await syncTx.AcquireInTransactionAsync("pg:sync-tx-ext2", logger)).Value.DisposeAsync();

        var hybridConn = new SyncConnWithDbCommand();
        var hybridTx = hybridConn.BeginTransaction();
        await (await hybridTx.TryAcquireInTransactionAsync("pg:hybrid-ext1", logger)).Value.DisposeAsync();
        await (await hybridTx.AcquireInTransactionAsync("pg:hybrid-ext2", logger)).Value.DisposeAsync();
    }

    private sealed class HybridDbTransaction(IDbConnection conn) : DbTransaction, IDbTransaction
    {
        public override IsolationLevel IsolationLevel => IsolationLevel.ReadCommitted;
        protected override DbConnection? DbConnection => null;
        IDbConnection? IDbTransaction.Connection => conn;
        public override void Commit() { }
        public override void Rollback() { }
    }

    private sealed class SyncConnWithDbCommand : IDbConnection
    {
        public int NonQueryAsyncCount;
        public string ConnectionString { get; set; } = string.Empty;
        public int ConnectionTimeout => 30;
        public string Database => "fake";
        public ConnectionState State => ConnectionState.Open;
        public IDbTransaction BeginTransaction() => new HybridDbTransaction(this);
        public IDbTransaction BeginTransaction(IsolationLevel il) => new HybridDbTransaction(this);
        public void ChangeDatabase(string databaseName) { }
        public void Close() { }
        public IDbCommand CreateCommand() => new FakeDbCommand
        {
            ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(true),
            ExecuteNonQueryAsyncHandler = (_, _) => { NonQueryAsyncCount++; return Task.FromResult(0); }
        };
        public void Dispose() { }
        public void Open() { }
    }

    private sealed class FakeSqlStateDbException(string sqlState) : DbException("Simulated PostgreSQL exception")
    {
        public override string? SqlState => sqlState;
    }

    private static FakeSqlStateDbException CreateDataSqlStateException()
    {
        var ex = new FakeSqlStateDbException("99999");
        ex.Data["SqlState"] = "40P01";
        return ex;
    }

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        private readonly bool _debugEnabled;
        private readonly bool _infoEnabled;
        public RecordingLogger(bool debugEnabled = true, bool infoEnabled = true)
        {
            _debugEnabled = debugEnabled;
            _infoEnabled = infoEnabled;
        }
        public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => logLevel switch
        {
            LogLevel.Debug => _debugEnabled,
            LogLevel.Information => _infoEnabled,
            _ => true
        };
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
