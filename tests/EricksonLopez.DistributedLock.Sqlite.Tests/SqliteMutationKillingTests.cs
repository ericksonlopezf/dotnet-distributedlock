// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.IO;
using System.Linq;
using System.Reflection;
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

[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace EricksonLopez.DistributedLock.Sqlite.Tests;

public sealed class SqliteMutationKillingTests : IDisposable
{
    private readonly string _dbPath;
    private readonly string _connStr;

    public SqliteMutationKillingTests()
    {
        _dbPath = Path.Combine(Path.GetTempPath(), $"eldl_sqlite_mk_{Guid.NewGuid():N}.db");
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
            // Ignore cleanup lock delay
        }
    }

    [Fact]
    public async Task SqliteLockOptions_AndExtensions_ValidateAllBoundariesAndDiWiring()
    {
        var defaults = new SqliteLockOptions();
        defaults.CommandTimeoutSeconds.Should().Be(30);
        defaults.LockTtl.Should().Be(TimeSpan.FromSeconds(60));
        defaults.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(20));
        defaults.RetryInterval.Should().Be(TimeSpan.FromMilliseconds(50));
        defaults.MaxRetryInterval.Should().Be(TimeSpan.FromMilliseconds(500));
        defaults.BackoffJitter.Should().BeTrue();
        defaults.Validate();

        Action actNegCmd = () => new SqliteLockOptions { CommandTimeoutSeconds = -1 }.Validate();
        actNegCmd.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("CommandTimeoutSeconds").WithMessage("*negative*");

        Action actSmallTtl = () => new SqliteLockOptions { LockTtl = TimeSpan.FromTicks(1) }.Validate();
        actSmallTtl.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("LockTtl").WithMessage("*1 millisecond*");

        Action actNegRetry = () => new SqliteLockOptions { RetryInterval = TimeSpan.FromTicks(-1) }.Validate();
        actNegRetry.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("RetryInterval").WithMessage("*negative*");

        Action actZeroMax = () => new SqliteLockOptions { MaxRetryInterval = TimeSpan.Zero }.Validate();
        actZeroMax.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("MaxRetryInterval").WithMessage("*greater than TimeSpan.Zero*");

        Action actEqualKa = () => new SqliteLockOptions { LockTtl = TimeSpan.FromSeconds(5), KeepaliveCadence = TimeSpan.FromSeconds(5) }.Validate();
        actEqualKa.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("KeepaliveCadence").WithMessage("*strictly less than LockTtl*");

        // Constructors invoke Validate()
        Action actCtorConn = () => _ = new SqliteDistributedLockProvider(new FakeDbConnection(), NullLogger<SqliteDistributedLockProvider>.Instance, new SqliteLockOptions { CommandTimeoutSeconds = -1 });
        actCtorConn.Should().Throw<ArgumentOutOfRangeException>();

        Action actCtorFac = () => _ = new SqliteDistributedLockProvider(() => new FakeDbConnection(), NullLogger<SqliteDistributedLockProvider>.Instance, new SqliteLockOptions { CommandTimeoutSeconds = -1 });
        actCtorFac.Should().Throw<ArgumentOutOfRangeException>();

        // KeepaliveCadence=null and LockTtl < default 20s KeepaliveCadence clamps automatically without throwing
        var shortTtlOpts = new SqliteLockOptions { LockTtl = TimeSpan.FromSeconds(9) };
        shortTtlOpts.Validate();
        shortTtlOpts.KeepaliveCadence = TimeSpan.Zero;
        shortTtlOpts.Validate();
        shortTtlOpts.KeepaliveCadence = null;
        shortTtlOpts.Validate();

        // DI AddSqliteDistributedLock (null services, bad connection string, valid connectionString + configure)
        IServiceCollection nullSc = null!;
        Action actNullConnStr = () => nullSc.AddSqliteDistributedLock(_connStr);
        actNullConnStr.Should().Throw<ArgumentNullException>().WithParameterName("services");

        Action actEmptyConnStr = () => new ServiceCollection().AddSqliteDistributedLock(" ");
        actEmptyConnStr.Should().Throw<ArgumentException>().WithParameterName("connectionString");

        var services = new ServiceCollection();
        services.AddSingleton<ILogger<SqliteDistributedLockProvider>>(NullLogger<SqliteDistributedLockProvider>.Instance);
        services.AddSqliteDistributedLock(_connStr, o => { o.CommandTimeoutSeconds = 19; o.KeepaliveCadence = TimeSpan.Zero; });
        using var sp = services.BuildServiceProvider();
        var resolved = sp.GetRequiredService<IDistributedLockProvider>();
        resolved.Should().BeOfType<SqliteDistributedLockProvider>();
        var r = await resolved.TryAcquireHandleAsync("sq:di-cs");
        r.IsSuccess.Should().BeTrue();
        await r.Value.DisposeAsync();
    }

    [Fact]
    public async Task SqliteDistributedLockProvider_AllSessionAmbientMetricsLogsRetryAndRecovery_CoverAllBranches()
    {
        var logger = new RecordingLogger<SqliteDistributedLockProvider>(debugEnabled: true);

        // 0. Argument ordering
        {
            var p = new SqliteDistributedLockProvider(() => new FakeDbConnection(), logger);
            await FluentActions.Awaiting(() => p.TryAcquireHandleAsync("", TimeSpan.FromSeconds(-2)))
                .Should().ThrowAsync<ArgumentException>().WithParameterName("resourceId");
            await FluentActions.Awaiting(() => p.TryAcquireHandleAsync("sq:ok", TimeSpan.FromSeconds(-2)))
                .Should().ThrowAsync<ArgumentOutOfRangeException>().WithParameterName("timeout");
        }

        // 1. Pre-canceled (session + ambient)
        using (var preCts = new CancellationTokenSource())
        {
            await preCts.CancelAsync();
            using (var m = new MetricsRecorder())
            {
                var pSess = new SqliteDistributedLockProvider(() => new FakeDbConnection(), logger);
                (await pSess.TryAcquireHandleAsync("sq:pre-s1", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                (await pSess.TryAcquireHandleAsync("sq:pre-s2", TimeSpan.FromSeconds(1), preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                (await pSess.AcquireHandleAsync("sq:pre-s3", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Count(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled).Should().Be(3);
            }

            using (var m = new MetricsRecorder())
            {
                var pAmb = new SqliteDistributedLockProvider(new FakeDbConnection(), logger);
                (await pAmb.TryAcquireHandleAsync("sq:pre-a1", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                (await pAmb.TryAcquireHandleAsync("sq:pre-a2", TimeSpan.FromSeconds(1), preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                (await pAmb.AcquireHandleAsync("sq:pre-a3", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Count(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled).Should().Be(3);
            }
        }

        // 2. Session & Ambient TryAcquireHandleAsync (success, closed conn opens, parameters, held, metrics, logs, errors)
        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection();
            c.SetState(ConnectionState.Closed);
            c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(7L);
            var p = new SqliteDistributedLockProvider(() => c, logger, new SqliteLockOptions { LockTtl = TimeSpan.FromSeconds(5), CommandTimeoutSeconds = 17 });
            var r = await p.TryAcquireHandleAsync("sq:s-ok");
            r.IsSuccess.Should().BeTrue();
            c.OpenAsyncCallCount.Should().Be(1);
            c.DisposeAsyncCallCount.Should().Be(0);
            r.Value.FencingToken.Should().Be(7L);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("sq:s-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);

            var upsertCmd = c.CommandsCreated.First(cmd => cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal));
            upsertCmd.Parameters["@ResourceId"].Value.Should().Be("sq:s-ok");
            upsertCmd.Parameters["@TtlSeconds"].Value.Should().Be("5.000");

            await r.Value.DisposeAsync();
            c.DisposeAsyncCallCount.Should().Be(1);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) ? 0 : 1)
            };
            var p = new SqliteDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("sq:s-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            c.DisposeAsyncCallCount.Should().Be(1);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("sq:s-held", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        }

        using (var m = new MetricsRecorder())
        {
            var pErr = new SqliteDistributedLockProvider(() => new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("sq-s-boom")
            }, logger);
            await FluentActions.Awaiting(() => pErr.TryAcquireHandleAsync("sq:s-err")).Should().ThrowAsync<InvalidOperationException>().WithMessage("*sq-s-boom*");
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("sq:s-err", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        // Ambient FakeSyncConnection + metrics + hold_duration + closed skip + warning on delete error
        using (var m = new MetricsRecorder())
        {
            var syncConn = new FakeSyncConnection();
            syncConn.ExecuteScalarHandler = _ => 11L;
            var pSync = new SqliteDistributedLockProvider(syncConn, logger, new SqliteLockOptions { CommandTimeoutSeconds = 14 });
            var r = await pSync.TryAcquireHandleAsync("sq:amb-sync");
            r.IsSuccess.Should().BeTrue();
            r.Value.FencingToken.Should().Be(11L);
            r.Value.HandleLostToken.Should().Be(CancellationToken.None);
            r.Value.LockId.Should().Be(DistributedLockExtensions.ComputeDeterministicLockId("sq:amb-sync"));
            syncConn.CommandsCreated[^1].CommandTimeout.Should().Be(14);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("sq:amb-sync", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
            await r.Value.DisposeAsync();
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient);
        }

        using (var m = new MetricsRecorder())
        {
            var ambConn = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) ? 0 : 1)
            };
            var pAmb = new SqliteDistributedLockProvider(ambConn, logger);
            (await pAmb.TryAcquireHandleAsync("sq:a-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);

            var ambErr = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("sq-a-boom") };
            var pAmbErr = new SqliteDistributedLockProvider(ambErr, logger);
            await FluentActions.Awaiting(() => pAmbErr.TryAcquireHandleAsync("sq:a-err")).Should().ThrowAsync<InvalidOperationException>().WithMessage("*sq-a-boom*");
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("sq:a-err", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        // 3. PollAcquireAsync session & ambient: backoff growth (*2 & Min), TimeSpan.MaxValue, deadlineCts, mid-cancel, timeout metrics, unexpected error
        using (var m = new MetricsRecorder())
        {
            var attempts = 0;
            var sessConn = new FakeDbConnection();
            sessConn.SetState(ConnectionState.Closed);
            sessConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
            {
                if (cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) && Interlocked.Increment(ref attempts) < 6)
                {
                    return Task.FromResult(0);
                }
                return Task.FromResult(1);
            };
            var p = new SqliteDistributedLockProvider(
                () => sessConn,
                logger,
                new SqliteLockOptions { RetryInterval = TimeSpan.FromMilliseconds(40), MaxRetryInterval = TimeSpan.FromMilliseconds(50), BackoffJitter = false, KeepaliveCadence = TimeSpan.Zero });
            var sw = Stopwatch.StartNew();
            var r = await p.TryAcquireHandleAsync("sq:s-backoff", TimeSpan.FromMilliseconds(900));
            sw.Stop();
            r.IsSuccess.Should().BeTrue();
            attempts.Should().Be(6);
            sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(150);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("sq:s-backoff", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
        }

        using (var m = new MetricsRecorder())
        {
            var hangSess = new SqliteDistributedLockProvider(() => new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = async (_, ct) => { await Task.Delay(Timeout.InfiniteTimeSpan, ct); return 0; }
            }, logger);
            (await hangSess.TryAcquireHandleAsync("sq:s-deadline", TimeSpan.FromMilliseconds(35))).Error.Should().Be(DistributedLockErrors.Timeout);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);

            using var sPollCts = new CancellationTokenSource();
            var cancelSess = new SqliteDistributedLockProvider(() => new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (_, _) => { sPollCts.Cancel(); throw new OperationCanceledException(sPollCts.Token); }
            }, logger);
            (await cancelSess.TryAcquireHandleAsync("sq:s-poll-cancel", TimeSpan.MaxValue, sPollCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            var ambAttempts = 0;
            var ambConn = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) && Interlocked.Increment(ref ambAttempts) < 6 ? 0 : 1)
            };
            var pAmb = new SqliteDistributedLockProvider(
                ambConn,
                logger,
                new SqliteLockOptions { RetryInterval = TimeSpan.FromMilliseconds(40), MaxRetryInterval = TimeSpan.FromMilliseconds(50), BackoffJitter = false });
            var sw = Stopwatch.StartNew();
            var r = await pAmb.AcquireHandleAsync("sq:a-backoff", Timeout.InfiniteTimeSpan);
            sw.Stop();
            r.IsSuccess.Should().BeTrue();
            ambAttempts.Should().Be(6);
            sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(150);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("sq:a-backoff", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();

            var hangAmb = new SqliteDistributedLockProvider(new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = async (_, ct) => { await Task.Delay(Timeout.InfiniteTimeSpan, ct); return 0; }
            }, logger);
            (await hangAmb.TryAcquireHandleAsync("sq:a-deadline", TimeSpan.FromMilliseconds(35))).Error.Should().Be(DistributedLockErrors.Timeout);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
        }

        // 4. Busy retries (5 attempts & exhaust), EnsureTableCreatedAsync SQLITE_BUSY fallback (null vs 1), real SQLite GC % 32 & > 100
        {
            var busy4 = 0;
            var c4 = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    if (cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) && Interlocked.Increment(ref busy4) < 5)
                    {
                        throw new SqliteException("busy", 5);
                    }
                    return Task.FromResult(1);
                }
            };
            var p4 = new SqliteDistributedLockProvider(() => c4, logger, new SqliteLockOptions { KeepaliveCadence = TimeSpan.Zero });
            var swBusy4 = Stopwatch.StartNew();
            var ok4 = await p4.TryAcquireHandleAsync("sq:busy-4");
            swBusy4.Stop();
            ok4.IsSuccess.Should().BeTrue();
            busy4.Should().Be(5);
            swBusy4.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(8);
            await ok4.Value.DisposeAsync();

            var busy5 = 0;
            var c5 = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    if (cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal))
                    {
                        Interlocked.Increment(ref busy5);
                        throw new SqliteException("locked", 6);
                    }
                    return Task.FromResult(1);
                }
            };
            var p5 = new SqliteDistributedLockProvider(() => c5, logger, new SqliteLockOptions { KeepaliveCadence = TimeSpan.Zero });
            (await p5.TryAcquireHandleAsync("sq:busy-5")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            busy5.Should().Be(5);

            // EnsureTableCreatedAsync busy fallback when table does NOT exist (returns null -> does NOT mark initialized)
            var ddlFail = true;
            var ddlConn = new FakeDbConnection { ConnectionString = "Data Source=ddl_missing_busy.db" };
            ddlConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
            {
                if (ddlFail && cmd.CommandText.Contains("CREATE TABLE", StringComparison.Ordinal))
                {
                    throw new SqliteException("busy", 5);
                }
                return Task.FromResult(1);
            };
            ddlConn.ExecuteScalarAsyncHandler = (cmd, _) =>
            {
                if (cmd.CommandText.Contains("sqlite_master", StringComparison.Ordinal))
                {
                    return Task.FromResult<object?>(null);
                }
                return Task.FromResult<object?>(1L);
            };
            var pDdl = new SqliteDistributedLockProvider(() => ddlConn, logger, new SqliteLockOptions { KeepaliveCadence = TimeSpan.Zero });
            await (await pDdl.TryAcquireHandleAsync("sq:ddl-retry1")).Value.DisposeAsync();
            ddlFail = false;
            await (await pDdl.TryAcquireHandleAsync("sq:ddl-retry2")).Value.DisposeAsync();
            ddlConn.CommandsCreated.Count(c => c.CommandText.Contains("CREATE TABLE", StringComparison.Ordinal)).Should().Be(2);
        }

        // Real SQLite expired-row GC (token % 32 == 0) + sequence pruning (token > 100)
        {
            using var realProv = new SqliteDistributedLockProvider(() => new SqliteConnection(_connStr), logger, new SqliteLockOptions { LockTtl = TimeSpan.FromSeconds(10), KeepaliveCadence = null });
            await (await realProv.TryAcquireHandleAsync("sq:init-real")).Value.DisposeAsync();
            await using (var seed = new SqliteConnection(_connStr))
            {
                await seed.OpenAsync();
                await using var cmd = seed.CreateCommand();
                cmd.CommandText = """
                    INSERT INTO __distributed_locks (resource_id, owner_id, acquired_at, expires_at, fencing_token)
                    VALUES ('sq:expired-other', 'o1', '2020-01-01T00:00:00.000Z', '2020-01-01T00:00:01.000Z', 1);
                    INSERT INTO __distributed_lock_sequence (token, resource_id, acquired_at)
                    VALUES (31, 'seed31', '2020-01-01T00:00:00.000Z');
                    """;
                await cmd.ExecuteNonQueryAsync();
            }

            var gcRes = await realProv.TryAcquireHandleAsync("sq:gc-trigger");
            gcRes.Value.FencingToken.Should().Be(32L);
            await gcRes.Value.DisposeAsync();

            await using (var check = new SqliteConnection(_connStr))
            {
                await check.OpenAsync();
                await using var q = check.CreateCommand();
                q.CommandText = "SELECT COUNT(*) FROM __distributed_locks WHERE resource_id = 'sq:expired-other';";
                Convert.ToInt64(await q.ExecuteScalarAsync()).Should().Be(0);

                q.CommandText = "INSERT INTO __distributed_lock_sequence (token, resource_id, acquired_at) VALUES (105, 'seed105', '2020-01-01T00:00:00.000Z');";
                await q.ExecuteNonQueryAsync();
            }

            var p106 = await realProv.TryAcquireHandleAsync("sq:prune-trigger");
            p106.Value.FencingToken.Should().Be(106L);
            await p106.Value.DisposeAsync();

            await using (var check2 = new SqliteConnection(_connStr))
            {
                await check2.OpenAsync();
                await using var q2 = check2.CreateCommand();
                q2.CommandText = "SELECT COUNT(*) FROM __distributed_lock_sequence WHERE token < 6;";
                Convert.ToInt64(await q2.ExecuteScalarAsync()).Should().Be(0);
            }
        }
    }

    [Fact]
    public async Task SqliteDistributedLockHandle_AndTransactionExtensions_CoverAllRemainingBranches()
    {
        // 1. SqliteDistributedLockHandle validation, KeepaliveCadence=Zero, live keepalive sync, closed ka, logs, metrics, _disposalCts disposed
        Action actBadTtl = () => _ = new SqliteDistributedLockHandle(new FakeDbConnection(), "sq:h", "o", NullLogger.Instance, TimeSpan.Zero);
        actBadTtl.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("lockTtl").WithMessage("*greater than TimeSpan.Zero*");
        Action actNegCmd = () => _ = new SqliteDistributedLockHandle(new FakeDbConnection(), "sq:h", "o", NullLogger.Instance, TimeSpan.FromSeconds(5), null, -1);
        actNegCmd.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("commandTimeoutSeconds");

        await using (var zeroKa = new SqliteDistributedLockHandle(new FakeDbConnection(), "sq:zero", "o", NullLogger.Instance, TimeSpan.FromSeconds(5), TimeSpan.Zero, 0))
        {
            typeof(SqliteDistributedLockHandle).GetField("_keepaliveTask", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(zeroKa).Should().BeNull();
        }

        // Closed keepalive logs warning, records distributed_lock.lost, cancels HandleLostToken, breaks cleanly
        using (var m = new MetricsRecorder())
        {
            var closedConn = new FakeDbConnection();
            var hLog = new RecordingLogger<SqliteDistributedLockHandle>();
            var h = new SqliteDistributedLockHandle(closedConn, "sq:h-closed", "o", hLog, TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(15), 11);
            closedConn.SetState(ConnectionState.Closed);
            var sw = Stopwatch.StartNew();
            while (!h.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 1000)
            {
                await Task.Delay(10);
            }
            h.HandleLostToken.IsCancellationRequested.Should().BeTrue();
            hLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("sq:h-closed", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "sqlite");
            await Task.Delay(35);
            closedConn.CommandsCreated.Should().BeEmpty();
            await h.DisposeAsync();
        }

        // Live keepalive sync + UPDATE params + Debug log on dispose + _disposalCts disposed + hold_duration
        using (var m = new MetricsRecorder())
        {
            var liveConn = new FakeDbConnection();
            var renewStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var allowRenew = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            FakeDbCommand? renewCmd = null;
            liveConn.ExecuteNonQueryAsyncHandler = async (cmd, _) =>
            {
                if (cmd.CommandText.Contains("UPDATE __distributed_locks", StringComparison.Ordinal))
                {
                    renewCmd = cmd;
                    renewStarted.TrySetResult();
                    await allowRenew.Task;
                    return 1;
                }
                return 1;
            };

            var dbgLog = new RecordingLogger<SqliteDistributedLockHandle>(debugEnabled: true);
            var h = new SqliteDistributedLockHandle(liveConn, "sq:h-live", "owner-live", dbgLog, TimeSpan.FromSeconds(7), TimeSpan.FromMilliseconds(15), 21);
            await renewStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            renewCmd!.CommandTimeout.Should().Be(21);
            renewCmd.Parameters["@TtlSeconds"].Value.Should().Be("7.000");
            renewCmd.Parameters["@ResourceId"].Value.Should().Be("sq:h-live");
            renewCmd.Parameters["@OwnerId"].Value.Should().Be("owner-live");

            var disp = h.DisposeAsync().AsTask();
            await Task.Delay(40);
            disp.IsCompleted.Should().BeFalse();
            allowRenew.TrySetResult();
            await disp.WaitAsync(TimeSpan.FromMilliseconds(600));
            h.HandleLostToken.IsCancellationRequested.Should().BeFalse();
            dbgLog.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("sq:h-live", StringComparison.Ordinal));
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession);

            var disposalCts = (CancellationTokenSource)typeof(SqliteDistributedLockHandle).GetField("_disposalCts", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(h)!;
            Action actDisposed = () => _ = disposalCts.Token;
            actDisposed.Should().Throw<ObjectDisposedException>();
        }

        // 2. SqliteTransactionLockExtensions argument ordering, metrics, logs, sync, committed tx
        var txLogger = new RecordingLogger<SqliteDistributedLockProvider>(debugEnabled: true);
        var txConn = new FakeDbConnection();
        var tx = new FakeDbTransaction(txConn);

        await FluentActions.Awaiting(() => ((IDbTransaction)tx).TryAcquireInTransactionAsync("", null!))
            .Should().ThrowAsync<ArgumentException>().WithParameterName("resourceId");
        await FluentActions.Awaiting(() => ((IDbTransaction)tx).AcquireInTransactionAsync("", null!))
            .Should().ThrowAsync<ArgumentException>().WithParameterName("resourceId");

        var committedTx = new FakeDbTransaction(txConn);
        committedTx.Commit();
        await FluentActions.Awaiting(() => ((IDbTransaction)committedTx).TryAcquireInTransactionAsync("sq:tx-chk", null!))
            .Should().ThrowAsync<ArgumentNullException>().WithParameterName("logger");
        await FluentActions.Awaiting(() => ((IDbTransaction)committedTx).AcquireInTransactionAsync("sq:tx-chk", null!))
            .Should().ThrowAsync<ArgumentNullException>().WithParameterName("logger");
        await FluentActions.Awaiting(() => ((IDbTransaction)committedTx).AcquireInTransactionAsync("sq:tx-chk", txLogger))
            .Should().ThrowAsync<InvalidOperationException>().WithMessage("*Transaction connection cannot be null.*");

        using (var preCts = new CancellationTokenSource())
        {
            await preCts.CancelAsync();
            using var m = new MetricsRecorder();
            (await ((IDbTransaction)tx).TryAcquireInTransactionAsync("sq:tx-pre", txLogger, preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            (await ((IDbTransaction)tx).AcquireInTransactionAsync("sq:tx-pre2", txLogger, preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Count(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled).Should().Be(2);
        }

        using (var m = new MetricsRecorder())
        {
            txConn.ExecuteNonQueryAsyncHandler = (_, _) => Task.FromResult(1);
            txConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(42L);
            var ok = await ((IDbTransaction)tx).TryAcquireInTransactionAsync("sq:tx-ok", txLogger);
            ok.IsSuccess.Should().BeTrue();
            ok.Value.FencingToken.Should().Be(42L);
            txLogger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("sq:tx-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await ok.Value.DisposeAsync();
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction);

            txConn.ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) ? 0 : 1);
            (await ((IDbTransaction)tx).TryAcquireInTransactionAsync("sq:tx-held", txLogger)).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);

            using var txMidCts = new CancellationTokenSource();
            txConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { if (cmd.CommandText.Contains("INSERT INTO", StringComparison.Ordinal)) { txMidCts.Cancel(); throw new OperationCanceledException(txMidCts.Token); } return Task.FromResult(1); };
            (await ((IDbTransaction)tx).TryAcquireInTransactionAsync("sq:tx-mid", txLogger, txMidCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Doubles.Should().NotContain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);

            using var txMidCts2 = new CancellationTokenSource();
            txConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { if (cmd.CommandText.Contains("INSERT INTO", StringComparison.Ordinal)) { txMidCts2.Cancel(); throw new OperationCanceledException(txMidCts2.Token); } return Task.FromResult(1); };
            (await ((IDbTransaction)tx).AcquireInTransactionAsync("sq:tx-mid2", txLogger, txMidCts2.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Count(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled).Should().BeGreaterThanOrEqualTo(2);
        }

        // AcquireInTransactionAsync backoff & Information log + DbTransaction overload
        using (var m = new MetricsRecorder())
        {
            var txCalls = 0;
            txConn.ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) && Interlocked.Increment(ref txCalls) < 3 ? 0 : 1);
            var acq = await ((DbTransaction)tx).AcquireInTransactionAsync("sq:tx-acq", txLogger);
            acq.IsSuccess.Should().BeTrue();
            txLogger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("sq:tx-acq", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await acq.Value.DisposeAsync();
        }
    }

    [Fact]
    public async Task SqliteMutationKillingTests_KillAllRemainingMutants()
    {
        var logger = new RecordingLogger<SqliteDistributedLockProvider>(debugEnabled: true);

        // 1. Dispose called ONCE disposes _initLock; disposed provider with pre-canceled token throws ObjectDisposedException on all 3 entrypoints
        {
            var dispProv = new SqliteDistributedLockProvider(() => new FakeDbConnection(), logger);
            var initLock = (SemaphoreSlim)typeof(SqliteDistributedLockProvider).GetField("_initLock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(dispProv)!;
            dispProv.Dispose();
            Action actInitLockDisposed = () => _ = initLock.Wait(0);
            actInitLockDisposed.Should().Throw<ObjectDisposedException>();

            using var preCts = new CancellationTokenSource();
            await preCts.CancelAsync();
            await dispProv.Invoking(p => p.TryAcquireHandleAsync("sq:disp", preCts.Token)).Should().ThrowAsync<ObjectDisposedException>();
            await dispProv.Invoking(p => p.TryAcquireHandleAsync("sq:disp", TimeSpan.FromSeconds(1), preCts.Token)).Should().ThrowAsync<ObjectDisposedException>();
            await dispProv.Invoking(p => p.AcquireHandleAsync("sq:disp", preCts.Token)).Should().ThrowAsync<ObjectDisposedException>();
        }

        // 2. TryAcquireHandleAsync mid-cancel metrics (session & ambient) + PollAcquireAsync ambient mid-cancel & unexpected error
        using (var m = new MetricsRecorder())
        {
            using var sMid = new CancellationTokenSource();
            var pS = new SqliteDistributedLockProvider(() => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => { sMid.Cancel(); throw new OperationCanceledException(sMid.Token); } }, logger);
            (await pS.TryAcquireHandleAsync("sq:s-mid", sMid.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);

            using var aMid = new CancellationTokenSource();
            var pA = new SqliteDistributedLockProvider(new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => { aMid.Cancel(); throw new OperationCanceledException(aMid.Token); } }, logger);
            (await pA.TryAcquireHandleAsync("sq:a-mid", aMid.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);

            using (var mAmbMid = new MetricsRecorder())
            {
                using var aPollMid = new CancellationTokenSource();
                var pAPoll = new SqliteDistributedLockProvider(new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => { aPollMid.Cancel(); throw new OperationCanceledException(aPollMid.Token); } }, logger);
                (await pAPoll.TryAcquireHandleAsync("sq:a-poll-mid", TimeSpan.FromSeconds(1), aPollMid.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                mAmbMid.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            var cSPollErr = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("sess-poll-boom") };
            var pSPollErr = new SqliteDistributedLockProvider(() => cSPollErr, logger);
            await pSPollErr.Invoking(p => p.TryAcquireHandleAsync("sq:s-poll-err", TimeSpan.FromSeconds(1))).Should().ThrowAsync<InvalidOperationException>().WithMessage("*sess-poll-boom*");
            cSPollErr.DisposeAsyncCallCount.Should().Be(1);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("sq:s-poll-err", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);

            // TimeSpan.Zero checks ct on CREATE TABLE & still executes 1 INSERT attempt (kills timeout >= TimeSpan.Zero)
            var zeroYieldAttempts = 0;
            var yieldConn = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = async (cmd, ct) =>
                {
                    ct.ThrowIfCancellationRequested();
                    if (cmd.CommandText.Contains("INSERT INTO", StringComparison.Ordinal))
                    {
                        Interlocked.Increment(ref zeroYieldAttempts);
                        await Task.Delay(15, ct);
                        return 0;
                    }
                    return 1;
                }
            };
            var pYield = new SqliteDistributedLockProvider(() => yieldConn, logger);
            (await pYield.TryAcquireHandleAsync("sq:s-zero-yield", TimeSpan.Zero)).Error.Should().Be(DistributedLockErrors.Timeout);
            zeroYieldAttempts.Should().Be(1);
            yieldConn.DisposeAsyncCallCount.Should().Be(1);

            // PollAcquireAsync ambient TimeSpan.Zero breaks on delay <= TimeSpan.Zero after 1 attempt (no CancelAfter on TimeSpan.Zero)
            var ambSleepCalls = 0;
            var pAmbRem0 = new SqliteDistributedLockProvider(new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    if (cmd.CommandText.Contains("INSERT INTO", StringComparison.Ordinal))
                    {
                        Interlocked.Increment(ref ambSleepCalls);
                        Thread.Sleep(25);
                        return Task.FromResult(0);
                    }
                    return Task.FromResult(1);
                }
            }, logger);
            (await pAmbRem0.TryAcquireHandleAsync("sq:a-rem0", TimeSpan.Zero)).Error.Should().Be(DistributedLockErrors.Timeout);
            ambSleepCalls.Should().Be(1);

            var pAPollErr = new SqliteDistributedLockProvider(new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("amb-poll-boom") }, logger);
            await pAPollErr.Invoking(p => p.TryAcquireHandleAsync("sq:a-poll-err", TimeSpan.FromSeconds(1))).Should().ThrowAsync<InvalidOperationException>().WithMessage("*amb-poll-boom*");
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("sq:a-poll-err", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        // 3. Foreign OCE on InfiniteTimeSpan rethrows OCE cleanly (deadlineCts is null && ... not ||)
        {
            var pSInf = new SqliteDistributedLockProvider(() => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => throw new OperationCanceledException("foreign-oce") }, logger);
            await pSInf.Invoking(p => p.AcquireHandleAsync("sq:s-foreign-oce")).Should().ThrowAsync<OperationCanceledException>();

            var pAInf = new SqliteDistributedLockProvider(new FakeDbConnection { ExecuteNonQueryAsyncHandler = (_, _) => throw new OperationCanceledException("foreign-oce") }, logger);
            await pAInf.Invoking(p => p.AcquireHandleAsync("sq:a-foreign-oce")).Should().ThrowAsync<OperationCanceledException>();
        }

        // 4. CreateDedicatedHandle KeepaliveCadence clamping boundaries (== LockTtl clamps to LockTtl/3; < LockTtl does NOT clamp; Zero disables)
        {
            var clampReqs = 0;
            var clampedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cClamp = new FakeDbConnection();
            cClamp.ExecuteNonQueryAsyncHandler = (cmd, _) =>
            {
                if (cmd.CommandText.Contains("UPDATE __distributed_locks SET expires_at", StringComparison.Ordinal) && Interlocked.Increment(ref clampReqs) >= 2)
                {
                    clampedTcs.TrySetResult();
                }
                return Task.FromResult(1);
            };
            var pClamp = new SqliteDistributedLockProvider(() => cClamp, logger, new SqliteLockOptions { LockTtl = TimeSpan.FromMilliseconds(300) });
            var hClamp = await pClamp.TryAcquireHandleAsync("sq:clamp-eq");
            await clampedTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(750));
            await hClamp.Value.DisposeAsync();

            var unclampUpdateCount = 0;
            var cUnclamp = new FakeDbConnection();
            cUnclamp.ExecuteNonQueryAsyncHandler = (cmd, _) =>
            {
                if (cmd.CommandText.Contains("UPDATE __distributed_locks SET expires_at", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref unclampUpdateCount);
                }
                return Task.FromResult(1);
            };
            var pUnclamp = new SqliteDistributedLockProvider(() => cUnclamp, logger, new SqliteLockOptions { LockTtl = TimeSpan.FromMilliseconds(450), KeepaliveCadence = TimeSpan.FromMilliseconds(400) });
            var hUnclamp = await pUnclamp.TryAcquireHandleAsync("sq:clamp-lt");
            await Task.Delay(210);
            Volatile.Read(ref unclampUpdateCount).Should().Be(0);
            await hUnclamp.Value.DisposeAsync();

            var pZeroKa = new SqliteDistributedLockProvider(() => new FakeDbConnection(), logger, new SqliteLockOptions { LockTtl = TimeSpan.FromMilliseconds(90), KeepaliveCadence = TimeSpan.Zero });
            var hZeroKa = await pZeroKa.TryAcquireHandleAsync("sq:clamp-zero");
            typeof(SqliteDistributedLockHandle).GetField("_keepaliveTask", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(hZeroKa.Value).Should().BeNull();
            await hZeroKa.Value.DisposeAsync();
        }
    }

    [Fact]
    public async Task SqliteDistributedLockProvider_BackoffAndClampingBoundaries_KillMutants()
    {
        var logger = new RecordingLogger<SqliteDistributedLockProvider>(debugEnabled: true);

        // 5. RetryInterval=Zero defaults to 50ms, MaxRetryInterval < RetryInterval uses Math.Max, BackoffJitter=true bounds, @OwnerId length=32
        {
            var zeroAttempts = 0;
            var cZero = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) && Interlocked.Increment(ref zeroAttempts) < 5 ? 0 : 1)
            };
            var pZeroRetry = new SqliteDistributedLockProvider(() => cZero, logger, new SqliteLockOptions { RetryInterval = TimeSpan.Zero, MaxRetryInterval = TimeSpan.FromMilliseconds(60), BackoffJitter = false, KeepaliveCadence = TimeSpan.Zero });
            var swZero = Stopwatch.StartNew();
            var rZero = await pZeroRetry.TryAcquireHandleAsync("sq:zero-retry", TimeSpan.FromMilliseconds(1200));
            swZero.Stop();
            rZero.IsSuccess.Should().BeTrue();
            swZero.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(140);
            cZero.CommandsCreated.First(c => c.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal)).Parameters["@OwnerId"].Value!.ToString()!.Length.Should().Be(32);
            await rZero.Value.DisposeAsync();

            // RetryInterval=5ms (< 50ms default, 20 delays = ~310ms on Windows vs >= 1000ms for 50ms fallback) distinguishes _options.RetryInterval from fallback 50.0
            var fastAttempts = 0;
            var pFastRetry = new SqliteDistributedLockProvider(
                () => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) && Interlocked.Increment(ref fastAttempts) < 21 ? 0 : 1) },
                logger,
                new SqliteLockOptions { RetryInterval = TimeSpan.FromMilliseconds(5), MaxRetryInterval = TimeSpan.FromMilliseconds(5), BackoffJitter = false, KeepaliveCadence = TimeSpan.Zero });
            var swFast = Stopwatch.StartNew();
            var rFast = await pFastRetry.TryAcquireHandleAsync("sq:fast-retry", TimeSpan.FromMilliseconds(3000));
            swFast.Stop();
            rFast.IsSuccess.Should().BeTrue();
            swFast.ElapsedMilliseconds.Should().BeLessThan(750);
            await rFast.Value.DisposeAsync();

            var maxAttempts = 0;
            var pMinMax = new SqliteDistributedLockProvider(
                () => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) && Interlocked.Increment(ref maxAttempts) < 5 ? 0 : 1) },
                logger,
                new SqliteLockOptions { RetryInterval = TimeSpan.FromMilliseconds(60), MaxRetryInterval = TimeSpan.FromMilliseconds(10), BackoffJitter = false, KeepaliveCadence = TimeSpan.Zero });
            var swMinMax = Stopwatch.StartNew();
            var rMinMax = await pMinMax.TryAcquireHandleAsync("sq:minmax", TimeSpan.FromMilliseconds(1200));
            swMinMax.Stop();
            rMinMax.IsSuccess.Should().BeTrue();
            swMinMax.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(140);
            await rMinMax.Value.DisposeAsync();

            var jitAttempts = 0;
            var pJitter = new SqliteDistributedLockProvider(
                () => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) && Interlocked.Increment(ref jitAttempts) < 15 ? 0 : 1) },
                logger,
                new SqliteLockOptions { RetryInterval = TimeSpan.FromMilliseconds(60), MaxRetryInterval = TimeSpan.FromMilliseconds(60), BackoffJitter = true, KeepaliveCadence = TimeSpan.Zero });
            var swJit = Stopwatch.StartNew();
            var rJit = await pJitter.TryAcquireHandleAsync("sq:jitter-avg", TimeSpan.FromSeconds(5));
            swJit.Stop();
            rJit.IsSuccess.Should().BeTrue();
            swJit.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(600);
            await rJit.Value.DisposeAsync();
        }
    }

    [Fact]
    public async Task SqliteDistributedLockProvider_EnsureTableCacheAndGenericTx_KillMutants()
    {
        var logger = new RecordingLogger<SqliteDistributedLockProvider>(debugEnabled: true);

        // 6. Concurrent EnsureTableCreatedAsync inner cache hit, recovery edge cases, generic FakeDbConnection TX Rollback/null fallback/>100 boundary
        {
            var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var ddlGate = 0;
            var concConn = new FakeDbConnection { ConnectionString = "Data Source=conc_init.db" };
            concConn.ExecuteNonQueryAsyncHandler = async (cmd, _) =>
            {
                if (cmd.CommandText.Contains("CREATE TABLE", StringComparison.Ordinal) && Interlocked.Increment(ref ddlGate) == 1)
                {
                    firstStarted.TrySetResult();
                    await releaseFirst.Task;
                }
                return 1;
            };
            var pConc = new SqliteDistributedLockProvider(() => concConn, logger, new SqliteLockOptions { KeepaliveCadence = TimeSpan.Zero });
            var t1 = pConc.TryAcquireHandleAsync("sq:conc1");
            await firstStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(500));
            var t2 = pConc.TryAcquireHandleAsync("sq:conc2");
            await Task.Delay(30);
            releaseFirst.TrySetResult();
            await (await t1).Value.DisposeAsync();
            await (await t2).Value.DisposeAsync();
            ddlGate.Should().Be(1);

            // Two distinct ConnectionStrings on same provider initialize separately; null ConnectionString distinct from "Stryker was here!"
            var dsIdx = 0;
            var dsConn1 = new FakeDbConnection { ConnectionString = "Data Source=ds1.db" };
            var dsConn2 = new FakeDbConnection { ConnectionString = "Data Source=ds2.db" };
            var dsStryker = new FakeDbConnection { ConnectionString = "Stryker was here!" };
            var dsNull = new FakeDbConnection { ConnectionString = null! };
            var pDs = new SqliteDistributedLockProvider(() => dsIdx++ switch { 0 => dsConn1, 1 => dsConn2, 2 => dsStryker, _ => dsNull }, logger, new SqliteLockOptions { KeepaliveCadence = TimeSpan.Zero });
            await (await pDs.TryAcquireHandleAsync("sq:ds1")).Value.DisposeAsync();
            await (await pDs.TryAcquireHandleAsync("sq:ds2")).Value.DisposeAsync();
            await (await pDs.TryAcquireHandleAsync("sq:ds3")).Value.DisposeAsync();
            await (await pDs.TryAcquireHandleAsync("sq:dsnull")).Value.DisposeAsync();
            dsConn1.CommandsCreated.Should().Contain(c => c.CommandText.Contains("CREATE TABLE", StringComparison.Ordinal));
            dsConn2.CommandsCreated.Should().Contain(c => c.CommandText.Contains("CREATE TABLE", StringComparison.Ordinal));
            dsNull.CommandsCreated.Should().Contain(c => c.CommandText.Contains("CREATE TABLE", StringComparison.Ordinal));

            var busyDdlCount = 0;
            var pBusyCache = new SqliteDistributedLockProvider(
                () => new FakeDbConnection
                {
                    ConnectionString = "Data Source=busy_cached.db",
                    ExecuteNonQueryAsyncHandler = (cmd, _) =>
                    {
                        if (cmd.CommandText.Contains("CREATE TABLE", StringComparison.Ordinal))
                        {
                            Interlocked.Increment(ref busyDdlCount);
                            throw new SqliteException("busy", 5);
                        }
                        return Task.FromResult(1);
                    },
                    ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1L)
                },
                logger,
                new SqliteLockOptions { KeepaliveCadence = TimeSpan.Zero });
            await (await pBusyCache.TryAcquireHandleAsync("sq:bc1")).Value.DisposeAsync();
            await (await pBusyCache.TryAcquireHandleAsync("sq:bc2")).Value.DisposeAsync();
            busyDdlCount.Should().Be(1);

            // Recovery edge cases: SqlErrorCode 1 without "no such table" rethrows on attempt 1 (not 2); errorCode 2 rethrows; "no such table" twice rethrows
            var badMsgCount = 0;
            var pBadMsg = new SqliteDistributedLockProvider(() => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => { if (cmd.CommandText.Contains("INSERT INTO", StringComparison.Ordinal)) { Interlocked.Increment(ref badMsgCount); throw new SqliteException("syntax error", 1); } return Task.FromResult(1); } }, logger);
            await pBadMsg.Invoking(p => p.TryAcquireHandleAsync("sq:err-msg")).Should().ThrowAsync<SqliteException>();
            badMsgCount.Should().Be(1);

            var pBadCode = new SqliteDistributedLockProvider(() => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => cmd.CommandText.Contains("INSERT INTO", StringComparison.Ordinal) ? throw new SqliteException("no such table", 2) : Task.FromResult(1) }, logger);
            await pBadCode.Invoking(p => p.TryAcquireHandleAsync("sq:err-code")).Should().ThrowAsync<SqliteException>();

            var pTwice = new SqliteDistributedLockProvider(() => new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => cmd.CommandText.Contains("INSERT INTO", StringComparison.Ordinal) ? throw new SqliteException("no such table", 1) : Task.FromResult(1) }, logger);
            await pTwice.Invoking(p => p.TryAcquireHandleAsync("sq:err-twice")).Should().ThrowAsync<SqliteException>();

            // Generic FakeDbConnection TX: RollbackCount=0 on success, RollbackCount=1 on 0 rows/throw, DBNull fencing fallback to 1L
            var cZeroTx = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) ? 0 : 1) };
            var pZeroTx = new SqliteDistributedLockProvider(() => cZeroTx, logger);
            (await pZeroTx.TryAcquireHandleAsync("sq:gen-zero")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            cZeroTx.TransactionsCreated.Should().ContainSingle(t => t.RollbackCount == 1);

            var cThrowTx = new FakeDbConnection { ExecuteNonQueryAsyncHandler = (cmd, _) => cmd.CommandText.Contains("UPDATE __distributed_locks SET fencing_token", StringComparison.Ordinal) ? throw new InvalidOperationException("gen-boom") : Task.FromResult(1) };
            var pThrowTx = new SqliteDistributedLockProvider(() => cThrowTx, logger);
            await pThrowTx.Invoking(p => p.TryAcquireHandleAsync("sq:gen-throw")).Should().ThrowAsync<InvalidOperationException>();
            cThrowTx.TransactionsCreated.Should().ContainSingle(t => t.RollbackCount == 1);

            var cNullSeq = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(DBNull.Value) };
            var pNullSeq = new SqliteDistributedLockProvider(() => cNullSeq, logger, new SqliteLockOptions { KeepaliveCadence = TimeSpan.Zero });
            var rNullSeq = await pNullSeq.TryAcquireHandleAsync("sq:gen-dbnull");
            rNullSeq.Value.FencingToken.Should().Be(1L);
            cNullSeq.TransactionsCreated.Should().ContainSingle(t => t.Committed && t.RollbackCount == 0);
            var updCmd = cNullSeq.CommandsCreated.First(c => c.CommandText.Contains("UPDATE __distributed_locks SET fencing_token", StringComparison.Ordinal));
            updCmd.Parameters["@FencingToken"].Value.Should().Be(1L);
            updCmd.Parameters["@ResourceId"].Value.Should().Be("sq:gen-dbnull");
            updCmd.Parameters["@OwnerId"].Value!.ToString()!.Length.Should().Be(32);
            await rNullSeq.Value.DisposeAsync();

            var c100 = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(100L) };
            await (await new SqliteDistributedLockProvider(() => c100, logger, new SqliteLockOptions { KeepaliveCadence = TimeSpan.Zero }).TryAcquireHandleAsync("sq:gen-100")).Value.DisposeAsync();
            c100.CommandsCreated.Should().NotContain(c => c.CommandText.Contains("DELETE FROM __distributed_lock_sequence", StringComparison.Ordinal));

            var c101 = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(101L) };
            await (await new SqliteDistributedLockProvider(() => c101, logger, new SqliteLockOptions { KeepaliveCadence = TimeSpan.Zero }).TryAcquireHandleAsync("sq:gen-101")).Value.DisposeAsync();
            var pruneCmd = c101.CommandsCreated.Single(c => c.CommandText.Contains("DELETE FROM __distributed_lock_sequence", StringComparison.Ordinal));
            pruneCmd.Parameters["@Threshold"].Value.Should().Be(1L);

            // Ambient handle DisposeAsync DELETE failure logs Warning
            var ambWarnLog = new RecordingLogger<SqliteDistributedLockProvider>();
            var cAmbDelErr = new FakeDbConnection();
            var pAmbDelErr = new SqliteDistributedLockProvider(cAmbDelErr, ambWarnLog);
            var hAmbDelErr = await pAmbDelErr.TryAcquireHandleAsync("sq:amb-del-err");
            cAmbDelErr.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("amb-del-boom");
            await hAmbDelErr.Value.DisposeAsync();
            ambWarnLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("sq:amb-del-err", StringComparison.Ordinal));
        }
    }

    [Fact]
    public async Task SqliteRealSchemaAndHandleBusyRetries_KillMutants()
    {
        var logger = new RecordingLogger<SqliteDistributedLockProvider>(debugEnabled: true);

        // 7. Real SQLite: PRAGMA busy_timeout == 1000, trailing extra column break, rowsAffected<=0 race, token==100 boundary
        {
            await using (var extraConn = new SqliteConnection(_connStr))
            {
                await extraConn.OpenAsync();
                await using var cmd = extraConn.CreateCommand();
                cmd.CommandText = """
                    CREATE TABLE IF NOT EXISTS __distributed_locks (
                        resource_id TEXT PRIMARY KEY,
                        owner_id TEXT NOT NULL,
                        acquired_at TEXT NOT NULL,
                        expires_at TEXT NOT NULL,
                        fencing_token INTEGER NOT NULL DEFAULT 0,
                        extra_col TEXT NULL
                    );
                    """;
                await cmd.ExecuteNonQueryAsync();
            }

            using var realP = new SqliteDistributedLockProvider(() => new SqliteConnection(_connStr), logger, new SqliteLockOptions { KeepaliveCadence = null });
            var rReal = await realP.TryAcquireHandleAsync("sq:real-edge");
            rReal.IsSuccess.Should().BeTrue();
            await rReal.Value.DisposeAsync();

            await using (var seedConn = new SqliteConnection(_connStr))
            {
                await seedConn.OpenAsync();
                using (var seedProv = new SqliteDistributedLockProvider(seedConn, logger))
                {
                    await (await seedProv.TryAcquireHandleAsync("sq:pragma-chk")).Value.DisposeAsync();
                }

                await using var pCmd = seedConn.CreateCommand();
                pCmd.CommandText = "PRAGMA busy_timeout;";
                Convert.ToInt64(await pCmd.ExecuteScalarAsync()).Should().Be(1000L);

                pCmd.CommandText = "INSERT INTO __distributed_lock_sequence (token, resource_id, acquired_at) VALUES (99, 'seed99', '2020-01-01T00:00:00.000Z');";
                await pCmd.ExecuteNonQueryAsync();
            }

            var r100 = await realP.TryAcquireHandleAsync("sq:real-100");
            r100.Value.FencingToken.Should().Be(100L);
            await r100.Value.DisposeAsync();

            await using (var chk = new SqliteConnection(_connStr))
            {
                await chk.OpenAsync();
                await using var cCmd = chk.CreateCommand();
                cCmd.CommandText = "SELECT COUNT(*) FROM __distributed_lock_sequence WHERE token = 99;";
                Convert.ToInt64(await cCmd.ExecuteScalarAsync()).Should().Be(1L);
            }
        }

        // 8. ExecuteNonQueryWithBusyRetryAsync via public SqliteDistributedLockHandle.DisposeAsync (7 busy retries succeed, 8 fail, constraint fails immediately)
        {
            var retryLog = new RecordingLogger<SqliteDistributedLockHandle>();
            var busy7 = 0;
            var cBusy7 = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (_, _) => Interlocked.Increment(ref busy7) < 8 ? throw new SqliteException("busy", 5) : Task.FromResult(1)
            };
            await new SqliteDistributedLockHandle(cBusy7, "sq:busy-ok7", "o", retryLog).DisposeAsync();
            busy7.Should().Be(8);
            retryLog.Entries.Should().NotContain(e => e.Level == LogLevel.Warning && e.Message.Contains("sq:busy-ok7", StringComparison.Ordinal));

            var busy8 = 0;
            var cBusy8 = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (_, _) => { Interlocked.Increment(ref busy8); throw new SqliteException("locked", 6); }
            };
            await new SqliteDistributedLockHandle(cBusy8, "sq:busy-fail8", "o", retryLog).DisposeAsync();
            busy8.Should().Be(8);
            retryLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("sq:busy-fail8", StringComparison.Ordinal));

            var nonBusy = 0;
            var cNonBusy = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (_, _) => { Interlocked.Increment(ref nonBusy); throw new SqliteException("constraint", 19); }
            };
            await new SqliteDistributedLockHandle(cNonBusy, "sq:nonbusy1", "o", retryLog).DisposeAsync();
            nonBusy.Should().Be(1);
            retryLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("sq:nonbusy1", StringComparison.Ordinal));
        }

        // 9. SqliteDistributedLockHandle: 0-row warning+metric, exception warning+metric, OCE during dispose, late error after _isDisposed=1, Delete warning log
        using (var m = new MetricsRecorder())
        {
            var zeroLog = new RecordingLogger<SqliteDistributedLockHandle>();
            var cZero = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("UPDATE __distributed_locks", StringComparison.Ordinal) ? 0 : 1)
            };
            var hZero = new SqliteDistributedLockHandle(cZero, "sq:h-0row", "o", zeroLog, TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(15));
            var sw0 = Stopwatch.StartNew();
            while (!hZero.HandleLostToken.IsCancellationRequested && sw0.ElapsedMilliseconds < 1000) await Task.Delay(10);
            hZero.HandleLostToken.IsCancellationRequested.Should().BeTrue();
            zeroLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("sq:h-0row", StringComparison.Ordinal));
            await Task.Delay(50);
            m.Longs.Count(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "sqlite").Should().Be(1);
            await hZero.DisposeAsync();
        }

        using (var m = new MetricsRecorder())
        {
            var errLog = new RecordingLogger<SqliteDistributedLockHandle>();
            var cErr = new FakeDbConnection
            {
                ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("ka-del-boom")
            };
            var hErr = new SqliteDistributedLockHandle(cErr, "sq:h-del-err", "o", errLog, TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(15));
            var swE = Stopwatch.StartNew();
            while (!hErr.HandleLostToken.IsCancellationRequested && swE.ElapsedMilliseconds < 1000) await Task.Delay(10);
            hErr.HandleLostToken.IsCancellationRequested.Should().BeTrue();
            errLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("renewal query failed", StringComparison.Ordinal));
            await Task.Delay(50);
            m.Longs.Count(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "sqlite").Should().Be(1);
            await hErr.DisposeAsync();
            errLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("Error releasing SQLite lock", StringComparison.Ordinal));
        }

        {
            var oceStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var oceGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cOce = new FakeDbConnection();
            cOce.ExecuteNonQueryAsyncHandler = async (cmd, ct) =>
            {
                if (cmd.CommandText.Contains("UPDATE __distributed_locks", StringComparison.Ordinal))
                {
                    oceStarted.TrySetResult();
                    await oceGate.Task;
                    throw new OperationCanceledException(ct);
                }
                return 1;
            };
            var hOce = new SqliteDistributedLockHandle(cOce, "sq:h-oce", "o", NullLogger.Instance, TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(15));
            await oceStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            var dOce = hOce.DisposeAsync().AsTask();
            await Task.Delay(25);
            oceGate.TrySetResult();
            await dOce.WaitAsync(TimeSpan.FromMilliseconds(600));
            hOce.HandleLostToken.IsCancellationRequested.Should().BeFalse();

            var lateStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var lateGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cLate = new FakeDbConnection();
            cLate.ExecuteNonQueryAsyncHandler = async (cmd, _) =>
            {
                if (cmd.CommandText.Contains("UPDATE __distributed_locks", StringComparison.Ordinal))
                {
                    lateStarted.TrySetResult();
                    await lateGate.Task;
                    throw new InvalidOperationException("late-err");
                }
                return 1;
            };
            var hLate = new SqliteDistributedLockHandle(cLate, "sq:h-late", "o", NullLogger.Instance, TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(15));
            await lateStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            var dLate = hLate.DisposeAsync().AsTask();
            await Task.Delay(25);
            lateGate.TrySetResult();
            await dLate.WaitAsync(TimeSpan.FromMilliseconds(600));
            hLate.HandleLostToken.IsCancellationRequested.Should().BeFalse();
        }
    }

    [Fact]
    public async Task SqliteTransactionLockExtensions_AllRemainingPaths_KillMutants()
    {
        // 10. SqliteTransactionLockExtensions: DBNull fencing fallback, committed mid-loop throw, delay cancel, backoff timing, active vs committed DisposeAsync, Warning log
        {
            var txLog = new RecordingLogger<SqliteDistributedLockProvider>();
            var txConn = new FakeDbConnection
            {
                ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(DBNull.Value)
            };
            var txActive = new FakeDbTransaction(txConn);
            var rDbNull = await ((IDbTransaction)txActive).TryAcquireInTransactionAsync("sq:tx-dbnull", txLog);
            rDbNull.Value.FencingToken.Should().Be(1L);
            txConn.CommandsCreated.Last(c => c.CommandText.Contains("RETURNING token", StringComparison.Ordinal)).Transaction.Should().Be(txActive);
            await rDbNull.Value.DisposeAsync();
            var delActiveCmd = txConn.CommandsCreated.Last(c => c.CommandText.Contains("DELETE FROM __distributed_locks", StringComparison.Ordinal));
            delActiveCmd.Transaction.Should().Be(txActive);

            var rCommitDisp = await ((IDbTransaction)txActive).TryAcquireInTransactionAsync("sq:tx-commit-disp", txLog);
            txActive.Commit();
            await rCommitDisp.Value.DisposeAsync();
            var delCommittedCmd = txConn.CommandsCreated.Last(c => c.CommandText.Contains("DELETE FROM __distributed_locks", StringComparison.Ordinal));
            delCommittedCmd.Transaction.Should().BeNull();

            // Mid-loop committed tx in AcquireInTransactionAsync throws InvalidOperationException
            var midCommitTx = new FakeDbTransaction(txConn);
            var midCount = 0;
            txConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
            {
                if (cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) && Interlocked.Increment(ref midCount) == 1)
                {
                    midCommitTx.Commit();
                    return Task.FromResult(0);
                }
                return Task.FromResult(1);
            };
            await FluentActions.Awaiting(() => ((IDbTransaction)midCommitTx).AcquireInTransactionAsync("sq:tx-mid-commit", txLog))
                .Should().ThrowAsync<InvalidOperationException>().WithMessage("*Transaction connection cannot be null.*");

            // Cancel during Task.Delay inside AcquireInTransactionAsync records StatusCanceled
            using (var m = new MetricsRecorder())
            {
                var delayTx = new FakeDbTransaction(txConn);
                txConn.ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) ? 0 : 1);
                using var delayCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(35));
                (await ((IDbTransaction)delayTx).AcquireInTransactionAsync("sq:tx-delay-cancel", txLog, delayCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            // FakeSyncConnection + FakeSyncTransaction verifies syncCmd.Transaction assignment in ExecuteNonQueryInternalAsync & ExecuteScalarInternalAsync
            var syncTxConn = new FakeSyncConnection { ExecuteScalarHandler = _ => 77L };
            var syncTx = syncTxConn.BeginTransaction();
            var rSyncTx = await syncTx.TryAcquireInTransactionAsync("sq:sync-tx-full", txLog);
            rSyncTx.Value.FencingToken.Should().Be(77L);
            syncTxConn.CommandsCreated.Should().OnlyContain(c => ReferenceEquals(c.Transaction, syncTx));
            ((IDataParameter)syncTxConn.CommandsCreated.Single(c => c.CommandText.Contains("RETURNING token", StringComparison.Ordinal)).Parameters["@ResourceId"]!).Value.Should().Be("sq:sync-tx-full");
            await rSyncTx.Value.DisposeAsync();

            // AcquireInTransactionAsync backoff growth (< 7 attempts: 25+50+100+200+250+250=875ms, vs Math.Max=7775ms > 3s, vs /2=49ms)
            {
                var boTx = new FakeDbTransaction(txConn);
                var boCount = 0;
                txConn.ExecuteNonQueryAsyncHandler = (cmd, _) => Task.FromResult(cmd.CommandText.Contains("INSERT INTO __distributed_locks", StringComparison.Ordinal) && Interlocked.Increment(ref boCount) < 7 ? 0 : 1);
                using var boCts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
                var swBo = Stopwatch.StartNew();
                var rBo = await ((IDbTransaction)boTx).AcquireInTransactionAsync("sq:tx-bo", txLog, boCts.Token);
                swBo.Stop();
                rBo.IsSuccess.Should().BeTrue();
                swBo.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(350);

                txConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("tx-del-boom");
                await rBo.Value.DisposeAsync();
                txLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("sq:tx-bo", StringComparison.Ordinal));
            }
        }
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
