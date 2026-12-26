// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using NSubstitute;
using Xunit;

namespace EricksonLopez.DistributedLock.MySql.Tests;

public sealed class MySqlMutationKillingTests
{
    [Fact]
    public void AddMySqlDistributedLock_NullServicesAndOptionDefaults_EnforceContracts()
    {
        IServiceCollection? nullServices = null;

        Action actFactory = () => nullServices!.AddMySqlDistributedLock((Func<DbConnection>)null!);
        actFactory.Should().Throw<ArgumentNullException>().Which.ParamName.Should().Be("services");

        Action actConnStr = () => nullServices!.AddMySqlDistributedLock(string.Empty);
        actConnStr.Should().Throw<ArgumentNullException>().Which.ParamName.Should().Be("services");

        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddMySqlDistributedLock("Server=localhost;Database=app;");
        using var sp = services.BuildServiceProvider();
        sp.GetRequiredService<IDistributedLockProvider>().Should().BeOfType<MySqlDistributedLockProvider>();

        var opts = new MySqlLockOptions();
        opts.CommandTimeoutSeconds.Should().Be(30);
        opts.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(10));
        opts.ScopeToDatabase.Should().BeFalse();
        opts.DatabaseScope.Should().BeNull();
        opts.MaxAcquisitionTimeoutSeconds.Should().Be(300);
        opts.RetryInterval.Should().Be(TimeSpan.FromMilliseconds(50));
        opts.BackoffJitter.Should().BeTrue();
    }

    [Fact]
    public async Task MySqlDistributedLockProvider_ConstructorsAndScalarInterpreter_ValidateInputs()
    {
        var conn = new FakeDbConnection();
        var bad = new MySqlLockOptions { CommandTimeoutSeconds = -1 };
        var logger = NullLogger<MySqlDistributedLockProvider>.Instance;

        Action actConnBad = () => _ = new MySqlDistributedLockProvider(conn, logger, bad);
        actConnBad.Should().Throw<ArgumentOutOfRangeException>();

        Action actFacBad = () => _ = new MySqlDistributedLockProvider(() => conn, logger, bad);
        actFacBad.Should().Throw<ArgumentOutOfRangeException>();

        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(null);
        var provider = new MySqlDistributedLockProvider(() => conn, logger);
        Func<Task> actNull = async () => await provider.TryAcquireHandleAsync("my:null-res");
        await actNull.Should().ThrowAsync<InvalidOperationException>().WithMessage("*my:null-res*");

        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(DBNull.Value);
        Func<Task> actDbNull = async () => await provider.TryAcquireHandleAsync("my:dbnull-res");
        await actDbNull.Should().ThrowAsync<InvalidOperationException>().WithMessage("*my:dbnull-res*");

        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);
        var held = await provider.TryAcquireHandleAsync("k");
        held.IsFailure.Should().BeTrue();

        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1);
        await using var acquired = (await provider.TryAcquireHandleAsync("k")).Value;
        acquired.ResourceId.Should().Be("k");
    }

    [Fact]
    public async Task MySqlDistributedLockProvider_ScopeAndKeyNormalization_EscapeColonsBackslashesAndHashOver64()
    {
        var captured = new List<string>();
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            if (cmd.Parameters.Contains("@Resource"))
            {
                captured.Add((string)cmd.Parameters["@Resource"].Value!);
            }

            return Task.FromResult<object?>(1);
        };

        // 1. ScopeToDatabase uses connection.Database when non-whitespace
        var dbScoped = new MySqlDistributedLockProvider(conn, NullLogger<MySqlDistributedLockProvider>.Instance, new MySqlLockOptions { ScopeToDatabase = true });
        await (await dbScoped.TryAcquireHandleAsync("res1")).Value.DisposeAsync();
        captured[0].Should().Be("test:res1");

        // 2. ScopeToDatabase ignores whitespace connection.Database
        var wsConn = Substitute.For<IDbConnection>();
        var wsCmd = Substitute.For<IDbCommand>();
        var wsParams = Substitute.For<IDataParameterCollection>();
        var wsResParam = Substitute.For<IDbDataParameter>();
        var wsToParam = Substitute.For<IDbDataParameter>();
        wsConn.Database.Returns("   ");
        wsConn.State.Returns(ConnectionState.Open);
        wsConn.CreateCommand().Returns(wsCmd);
        wsCmd.Parameters.Returns(wsParams);
        wsCmd.CreateParameter().Returns(wsResParam, wsToParam);
        wsCmd.ExecuteScalar().Returns(1);
        var wsProvider = new MySqlDistributedLockProvider(wsConn, NullLogger<MySqlDistributedLockProvider>.Instance, new MySqlLockOptions { ScopeToDatabase = true });
        var wsHandle = await wsProvider.TryAcquireHandleAsync("ws-res");
        wsHandle.IsSuccess.Should().BeTrue();
        wsResParam.Value.Should().Be("ws-res");
        await wsHandle.Value.DisposeAsync();

        // 3. DatabaseScope escapes '\' and ':' cleanly (including leading ':') while leaving unescaped scopes intact
        var bsConn = new FakeDbConnection();
        string? bsCaptured = null;
        bsConn.ExecuteScalarAsyncHandler = (cmd, _) => { bsCaptured = (string?)cmd.Parameters["@Resource"].Value; return Task.FromResult<object?>(1); };
        var bsProvider = new MySqlDistributedLockProvider(() => bsConn, NullLogger<MySqlDistributedLockProvider>.Instance, new MySqlLockOptions { DatabaseScope = @"t\a:b", KeepaliveCadence = null });
        await (await bsProvider.TryAcquireHandleAsync("k")).Value.DisposeAsync();
        bsCaptured.Should().Be(@"t\\a\:b:k");

        var colon0Provider = new MySqlDistributedLockProvider(() => bsConn, NullLogger<MySqlDistributedLockProvider>.Instance, new MySqlLockOptions { DatabaseScope = ":p", KeepaliveCadence = null });
        await (await colon0Provider.TryAcquireHandleAsync("k")).Value.DisposeAsync();
        bsCaptured.Should().Be(@"\:p:k");

        // 4. Exactly 64 chars preserved verbatim; 65..84 chars stackalloc (<256 maxBytes); >= 90 chars ArrayPool
        var plain = new MySqlDistributedLockProvider(() => conn, NullLogger<MySqlDistributedLockProvider>.Instance, new MySqlLockOptions { KeepaliveCadence = null });
        var key64 = new string('A', 64);
        await (await plain.TryAcquireHandleAsync(key64)).Value.DisposeAsync();
        captured.Should().Contain(key64);

        var key70 = new string('B', 70);
        await (await plain.TryAcquireHandleAsync(key70)).Value.DisposeAsync();
        captured.Should().Contain(v => v.Length == 64 && v != key70);

        var key120 = new string('C', 120);
        await (await plain.TryAcquireHandleAsync(key120)).Value.DisposeAsync();
        captured.Should().Contain(v => v.Length == 64 && v != key120);
    }

    [Fact]
    public async Task MySqlDistributedLockProvider_IsolatedMetricsLogsAndErrors_CoverAllAcquisitionPaths()
    {
        var logger = new RecordingLogger<MySqlDistributedLockProvider>(debugEnabled: true);

        // 1. Pre-canceled 2-arg & 3-arg & blocking for session and ambient
        using (var preCts = new CancellationTokenSource())
        {
            await preCts.CancelAsync();

            using (var m = new MetricsRecorder())
            {
                var p = new MySqlDistributedLockProvider(() => new FakeDbConnection(), logger);
                (await p.TryAcquireHandleAsync("m:pre1", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                var p = new MySqlDistributedLockProvider(() => new FakeDbConnection(), logger);
                (await p.TryAcquireHandleAsync("m:pre2", TimeSpan.FromSeconds(1), preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                var p = new MySqlDistributedLockProvider(() => new FakeDbConnection(), logger);
                (await p.AcquireHandleAsync("m:pre3", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                var p = new MySqlDistributedLockProvider(new FakeDbConnection(), logger);
                (await p.TryAcquireHandleAsync("m:amb-pre1", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                var p = new MySqlDistributedLockProvider(new FakeDbConnection(), logger);
                (await p.TryAcquireHandleAsync("m:amb-pre2", TimeSpan.FromSeconds(1), preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }

            using (var m = new MetricsRecorder())
            {
                var p = new MySqlDistributedLockProvider(new FakeDbConnection(), logger);
                (await p.AcquireHandleAsync("m:amb-pre3", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
                m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
            }
        }

        // 2. Session 2-arg acquired, already_held, deadlock(1213), mid-cancel, unexpected error (plus OpenAsync canceling ct)
        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1);
            var p = new MySqlDistributedLockProvider(() => c, logger, new MySqlLockOptions { KeepaliveCadence = null });
            var r = await p.TryAcquireHandleAsync("m:s-ok");
            r.IsSuccess.Should().BeTrue();
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);
            var p = new MySqlDistributedLockProvider(() => c, logger, new MySqlLockOptions { KeepaliveCadence = null });
            (await p.TryAcquireHandleAsync("m:s-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("m:s-held", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => throw CreateMySqlException(1213);
            var p = new MySqlDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("m:s-dl")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("m:s-dl", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            var c = new FakeDbConnection();
            c.SetState(ConnectionState.Closed);
            c.OpenAsyncHandler = _ => { midCts.Cancel(); return Task.CompletedTask; };
            var p = new MySqlDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("m:s-open-cancel", midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            c.CommandsCreated.Should().BeEmpty();
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => throw new InvalidOperationException("s-boom");
            var p = new MySqlDistributedLockProvider(() => c, logger);
            await FluentActions.Awaiting(() => p.TryAcquireHandleAsync("m:s-err")).Should().ThrowAsync<InvalidOperationException>();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("m:s-err", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        // 3. Ambient 2-arg acquired (with double-dispose + release variants), already_held, deadlock, mid-cancel + Sync ambient
        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1) };
            var p = new MySqlDistributedLockProvider(c, logger);
            var r = await p.TryAcquireHandleAsync("m:a-ok");
            r.IsSuccess.Should().BeTrue();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("m:a-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
            await r.Value.DisposeAsync();
            c.CommandsCreated.FindAll(cmd => cmd.CommandText.Contains("RELEASE_LOCK", StringComparison.Ordinal)).Should().ContainSingle();
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient);
        }

        // Ambient release variants (null, DBNull, 0 warning, exception warning) + sync ambient release variants
        foreach (var relVal in new object?[] { null, DBNull.Value })
        {
            var ambConn = new FakeDbConnection { ExecuteScalarAsyncHandler = (cmd, _) => Task.FromResult<object?>(cmd.CommandText.Contains("GET_LOCK", StringComparison.Ordinal) ? 1 : relVal) };
            var ambLog = new RecordingLogger<MySqlDistributedLockProvider>();
            var h = (await new MySqlDistributedLockProvider(ambConn, ambLog).TryAcquireHandleAsync("m:amb-nil")).Value;
            await h.DisposeAsync();
            ambLog.Entries.Should().NotContain(e => e.Level == LogLevel.Warning);
        }

        {
            var syncAmb = new FakeSyncConnection { ExecuteScalarHandler = cmd => cmd.CommandText.Contains("GET_LOCK", StringComparison.Ordinal) ? 1 : 0 };
            var syncLog = new RecordingLogger<MySqlDistributedLockProvider>();
            var h = (await new MySqlDistributedLockProvider(syncAmb, syncLog).TryAcquireHandleAsync("m:sync-rel0")).Value;
            await h.DisposeAsync();
            var rel = syncAmb.CommandsCreated[^1];
            rel.CommandText.Should().Be("SELECT RELEASE_LOCK(@Resource);");
            ((IDbDataParameter)rel.Parameters["@Resource"]).ParameterName.Should().Be("@Resource");
            ((IDbDataParameter)rel.Parameters["@Resource"]).Value.Should().Be("m:sync-rel0");
            syncLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("m:sync-rel0", StringComparison.Ordinal));
        }

        {
            var syncAmbErr = new FakeSyncConnection { ExecuteScalarHandler = cmd => cmd.CommandText.Contains("GET_LOCK", StringComparison.Ordinal) ? 1 : throw new InvalidOperationException("sync-rel-err") };
            var syncErrLog = new RecordingLogger<MySqlDistributedLockProvider>();
            var h = (await new MySqlDistributedLockProvider(syncAmbErr, syncErrLog).TryAcquireHandleAsync("m:sync-rel-ex")).Value;
            await h.DisposeAsync();
            syncErrLog.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("m:sync-rel-ex", StringComparison.Ordinal));
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0) };
            var p = new MySqlDistributedLockProvider(c, logger);
            (await p.TryAcquireHandleAsync("m:a-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw CreateMySqlException(1213) };
            var p = new MySqlDistributedLockProvider(c, logger);
            (await p.TryAcquireHandleAsync("m:a-dl")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("m:a-dl", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => { midCts.Cancel(); throw new OperationCanceledException(midCts.Token); };
            var p = new MySqlDistributedLockProvider(c, logger);
            (await p.TryAcquireHandleAsync("m:a-mid", midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        // 4. 3-arg TryAcquireHandleAsync(timeout) session + ambient + TimeSpan.MaxValue CommandTimeout=0
        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection();
            FakeDbCommand? capCmd = null;
            c.ExecuteScalarAsyncHandler = (cmd, _) => { capCmd = cmd; return Task.FromResult<object?>(1); };
            var p = new MySqlDistributedLockProvider(() => c, logger, new MySqlLockOptions { CommandTimeoutSeconds = 9, KeepaliveCadence = null });
            var r = await p.TryAcquireHandleAsync("m:t-s-ok", TimeSpan.FromSeconds(2));
            r.IsSuccess.Should().BeTrue();
            c.DisposeAsyncCallCount.Should().Be(0);
            capCmd!.CommandText.Should().Be("SELECT GET_LOCK(@Resource, @Timeout);");
            capCmd.Parameters["@Timeout"].Value.Should().Be(2);
            capCmd.CommandTimeout.Should().Be(17); // Max(9, 2+15)
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("m:t-s-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
        }

        // CommandTimeout boundary around int.MaxValue - 15
        {
            var cBoundary = new FakeDbConnection();
            FakeDbCommand? cmd1 = null;
            cBoundary.ExecuteScalarAsyncHandler = (cmd, _) => { if (cmd.CommandText.Contains("GET_LOCK", StringComparison.Ordinal)) cmd1 = cmd; return Task.FromResult<object?>(1); };
            var pBoundary = new MySqlDistributedLockProvider(() => cBoundary, logger, new MySqlLockOptions { KeepaliveCadence = null });
            await (await pBoundary.TryAcquireHandleAsync("m:cmd-eq", TimeSpan.FromSeconds(int.MaxValue - 15))).Value.DisposeAsync();
            cmd1!.CommandTimeout.Should().Be(0);

            FakeDbCommand? cmd2 = null;
            cBoundary.ExecuteScalarAsyncHandler = (cmd, _) => { if (cmd.CommandText.Contains("GET_LOCK", StringComparison.Ordinal)) cmd2 = cmd; return Task.FromResult<object?>(1); };
            await (await pBoundary.TryAcquireHandleAsync("m:cmd-lt", TimeSpan.FromSeconds(int.MaxValue - 16))).Value.DisposeAsync();
            cmd2!.CommandTimeout.Should().Be(int.MaxValue - 1);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection();
            FakeDbCommand? capCmd = null;
            c.ExecuteScalarAsyncHandler = (cmd, _) => { capCmd = cmd; return Task.FromResult<object?>(0); };
            var p = new MySqlDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("m:t-s-to", TimeSpan.MaxValue)).Error.Should().Be(DistributedLockErrors.Timeout);
            capCmd!.Parameters["@Timeout"].Value.Should().Be(int.MaxValue);
            capCmd.CommandTimeout.Should().Be(0);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("m:t-s-to", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw CreateMySqlException(3058) };
            var p = new MySqlDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("m:t-s-dl", TimeSpan.FromSeconds(1))).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("m:t-s-dl", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => { midCts.Cancel(); throw new OperationCanceledException(midCts.Token); };
            var p = new MySqlDistributedLockProvider(() => c, logger);
            (await p.TryAcquireHandleAsync("m:t-s-mid", TimeSpan.FromSeconds(1), midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw new InvalidOperationException("t-s-boom") };
            var p = new MySqlDistributedLockProvider(() => c, logger);
            await FluentActions.Awaiting(() => p.TryAcquireHandleAsync("m:t-s-err", TimeSpan.FromSeconds(1))).Should().ThrowAsync<InvalidOperationException>();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("m:t-s-err", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1) };
            var p = new MySqlDistributedLockProvider(c, logger);
            var r = await p.TryAcquireHandleAsync("m:t-a-ok", TimeSpan.FromSeconds(1));
            r.IsSuccess.Should().BeTrue();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("m:t-a-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0) };
            var p = new MySqlDistributedLockProvider(c, logger);
            (await p.TryAcquireHandleAsync("m:t-a-to", TimeSpan.FromSeconds(1))).Error.Should().Be(DistributedLockErrors.Timeout);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw CreateMySqlException(1213) };
            var p = new MySqlDistributedLockProvider(c, logger);
            (await p.TryAcquireHandleAsync("m:t-a-dl", TimeSpan.FromSeconds(1))).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("m:t-a-dl", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => { midCts.Cancel(); throw new OperationCanceledException(midCts.Token); };
            var p = new MySqlDistributedLockProvider(c, logger);
            (await p.TryAcquireHandleAsync("m:t-a-mid", TimeSpan.FromSeconds(1), midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        // 5. Blocking AcquireHandleAsync session & ambient (acquired, fast-fail timeout, deadlock, mid-cancel, unexpected error)
        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1) };
            var p = new MySqlDistributedLockProvider(() => c, logger, new MySqlLockOptions { KeepaliveCadence = null });
            var r = await p.AcquireHandleAsync("m:b-s-ok");
            r.IsSuccess.Should().BeTrue();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("m:b-s-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
        }

        using (var m = new MetricsRecorder())
        {
            var calls = 0;
            var p = new MySqlDistributedLockProvider(() =>
            {
                if (Interlocked.Increment(ref calls) > 5)
                {
                    throw new InvalidOperationException("Infinite retry loop detected.");
                }

                return new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0) };
            }, logger, new MySqlLockOptions { MaxAcquisitionTimeoutSeconds = 1 });
            (await p.AcquireHandleAsync("m:b-s-to")).Error.Should().Be(DistributedLockErrors.Timeout);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw CreateMySqlException(1213) };
            var p = new MySqlDistributedLockProvider(() => c, logger);
            (await p.AcquireHandleAsync("m:b-s-dl")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("m:b-s-dl", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => { midCts.Cancel(); throw new OperationCanceledException(midCts.Token); };
            var p = new MySqlDistributedLockProvider(() => c, logger);
            (await p.AcquireHandleAsync("m:b-s-mid", midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw new InvalidOperationException("b-s-boom") };
            var p = new MySqlDistributedLockProvider(() => c, logger);
            await FluentActions.Awaiting(() => p.AcquireHandleAsync("m:b-s-err")).Should().ThrowAsync<InvalidOperationException>();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("m:b-s-err", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        using (var m = new MetricsRecorder())
        {
            var calls = 0;
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = async (_, ct) =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    await Task.Delay(550, ct);
                    return 0;
                }

                return 1;
            };
            var p = new MySqlDistributedLockProvider(c, logger, new MySqlLockOptions { MaxAcquisitionTimeoutSeconds = 1 });
            var r = await p.AcquireHandleAsync("m:b-a-ok");
            r.IsSuccess.Should().BeTrue();
            calls.Should().Be(2);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("m:b-a-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await r.Value.DisposeAsync();
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0) };
            var p = new MySqlDistributedLockProvider(c, logger, new MySqlLockOptions { MaxAcquisitionTimeoutSeconds = 1 });
            (await p.AcquireHandleAsync("m:b-a-to")).Error.Should().Be(DistributedLockErrors.Timeout);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
        }

        using (var m = new MetricsRecorder())
        {
            var c = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => throw CreateMySqlException(1213) };
            var p = new MySqlDistributedLockProvider(c, logger);
            (await p.AcquireHandleAsync("m:b-a-dl")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("m:b-a-dl", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => { midCts.Cancel(); throw new OperationCanceledException(midCts.Token); };
            var p = new MySqlDistributedLockProvider(c, logger);
            (await p.AcquireHandleAsync("m:b-a-mid", midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }
    }

    [Fact]
    public async Task MySqlDistributedLockHandle_KeepaliveAndReleaseDiagnostics_CoverAllPaths()
    {
        Action actBadTimeout = () => _ = new MySqlDistributedLockHandle(
            new FakeDbConnection(), "r", "r", NullLogger.Instance, commandTimeoutSeconds: -1);
        actBadTimeout.Should().Throw<ArgumentOutOfRangeException>();

        // 1. Live keepalive awaits _keepaliveTask on DisposeAsync + logs Debug release when scalar == 1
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

            return 1;
        };

        var dbgLogger = new RecordingLogger<MySqlDistributedLockHandle>(debugEnabled: true);
        using (var m = new MetricsRecorder())
        {
            var h = new MySqlDistributedLockHandle(liveConn, "my:live", "my:live", dbgLogger, TimeSpan.FromMilliseconds(15), 21);
            await pingStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            pingCmd!.CommandTimeout.Should().Be(21);

            var disposeTask = h.DisposeAsync().AsTask();
            await Task.Delay(50);
            disposeTask.IsCompleted.Should().BeFalse();
            allowPingFinish.TrySetResult();
            await disposeTask.WaitAsync(TimeSpan.FromMilliseconds(600));
            h.HandleLostToken.IsCancellationRequested.Should().BeFalse();

            var relCmd = liveConn.CommandsCreated.Find(c => c.CommandText.Contains("RELEASE_LOCK", StringComparison.Ordinal));
            relCmd!.CommandText.Should().Be("SELECT RELEASE_LOCK(@Resource);");
            relCmd.CommandTimeout.Should().Be(21);
            dbgLogger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("Released MySQL lock", StringComparison.Ordinal));
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("provider") == "mysql");
        }

        // 2. Closed connection keepalive records distributed_lock.lost and breaks after 1 warning
        using (var m = new MetricsRecorder())
        {
            var closedConn = new FakeDbConnection();
            closedConn.Close();
            var warnLogger = new RecordingLogger<MySqlDistributedLockHandle>(debugEnabled: false);
            var lostTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var h = new MySqlDistributedLockHandle(closedConn, "my:closed", "my:closed", warnLogger, TimeSpan.FromMilliseconds(15), 10);
            using var reg = h.HandleLostToken.Register(() => lostTcs.TrySetResult());
            await lostTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            await Task.Delay(60);
            await h.DisposeAsync();
            warnLogger.Entries.Should().ContainSingle(e => e.Level == LogLevel.Warning && e.Message.Contains("no longer open", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "mysql");
        }

        // 3. Keepalive exception logs warning, emits lost, breaks after 1 call; release throws logs warning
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
                    throw new InvalidOperationException("ka fail");
                }

                throw new InvalidOperationException("rel fail");
            };
            var errLogger = new RecordingLogger<MySqlDistributedLockHandle>(debugEnabled: false);
            var h = new MySqlDistributedLockHandle(errConn, "my:errka", "my:errka", errLogger, TimeSpan.FromMilliseconds(15), 10);
            await kaTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            await Task.Delay(60);
            kaCalls.Should().Be(1);
            await h.DisposeAsync();
            errLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("keepalive failed", StringComparison.Ordinal));
            errLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("Error releasing MySQL lock", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "mysql");
        }

        // 4. Release returns 0 vs DBNull.Value warnings
        var zeroConn = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0) };
        var zeroLogger = new RecordingLogger<MySqlDistributedLockHandle>();
        await new MySqlDistributedLockHandle(zeroConn, "my:z", "my:z", zeroLogger).DisposeAsync();
        zeroLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("session no longer owned", StringComparison.Ordinal));

        var nullConn = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(DBNull.Value) };
        var nullLogger = new RecordingLogger<MySqlDistributedLockHandle>();
        await new MySqlDistributedLockHandle(nullConn, "my:n", "my:n", nullLogger).DisposeAsync();
        nullLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("lock did not exist", StringComparison.Ordinal));

        // 5. Late keepalive error after DisposeAsync sets _isDisposed=1 does NOT cancel HandleLostToken + OCE breaks cleanly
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

            return 1;
        };
        var lateHandle = new MySqlDistributedLockHandle(lateConn, "my:late", "my:late", NullLogger.Instance, TimeSpan.FromMilliseconds(15), 10);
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

            return 1;
        };
        var oceHandle = new MySqlDistributedLockHandle(oceConn, "my:oce", "my:oce", NullLogger.Instance, TimeSpan.FromMilliseconds(15), 10);
        await oceStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        var oceDispose = oceHandle.DisposeAsync().AsTask();
        await Task.Delay(30);
        oceGate.TrySetResult();
        await oceDispose.WaitAsync(TimeSpan.FromMilliseconds(600));
        oceHandle.HandleLostToken.IsCancellationRequested.Should().BeFalse();
    }

    [Fact]
    public async Task MySqlTransactionLockExtensions_AllPathsAndSyncConnection_CoverLogsMetricsAndSql()
    {
        var logger = new RecordingLogger<MySqlDistributedLockProvider>();
        var dbConn = new FakeDbConnection();
        var dbTx = new FakeDbTransaction(dbConn);

        // Null & completed transaction guards
        IDbTransaction nullTx = null!;
        await FluentActions.Awaiting(() => nullTx.TryAcquireInTransactionAsync("r", logger)).Should().ThrowAsync<ArgumentNullException>();
        await FluentActions.Awaiting(() => nullTx.AcquireInTransactionAsync("r", logger)).Should().ThrowAsync<ArgumentNullException>();

        using (var preCts = new CancellationTokenSource())
        {
            await preCts.CancelAsync();
            await FluentActions.Awaiting(() => dbTx.TryAcquireInTransactionAsync("r", null!, null, preCts.Token))
                .Should().ThrowAsync<ArgumentNullException>().Where(e => e.ParamName == "logger");
            await FluentActions.Awaiting(() => dbTx.AcquireInTransactionAsync("r", null!, null, preCts.Token))
                .Should().ThrowAsync<ArgumentNullException>().Where(e => e.ParamName == "logger");

            using var m1 = new MetricsRecorder();
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("my:tx-pre1", logger, null, preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m1.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);

            using var m2 = new MetricsRecorder();
            (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("my:tx-pre2", logger, null, preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m2.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        // Invalid options validate checks on both TryAcquireInTransactionAsync & AcquireInTransactionAsync
        var badOpts = new MySqlLockOptions { CommandTimeoutSeconds = -1 };
        await FluentActions.Awaiting(() => ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("my:tx-bad1", logger, badOpts))
            .Should().ThrowAsync<ArgumentOutOfRangeException>();
        await FluentActions.Awaiting(() => ((IDbTransaction)dbTx).AcquireInTransactionAsync("my:tx-bad2", logger, badOpts))
            .Should().ThrowAsync<ArgumentOutOfRangeException>();

        // TryAcquire & Acquire success, already_held, blocking chunk retry & timeout, deadlock, mid-cancel
        var opts = new MySqlLockOptions { CommandTimeoutSeconds = 11, MaxAcquisitionTimeoutSeconds = 1 };
        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1);
            var ok = await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("my:tx-ok", logger, opts);
            ok.IsSuccess.Should().BeTrue();
            dbConn.CommandsCreated[^1].CommandText.Should().Be("SELECT GET_LOCK(@Resource, 0);");
            dbConn.CommandsCreated[^1].CommandTimeout.Should().Be(11);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("my:tx-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await ok.Value.DisposeAsync();
            dbConn.CommandsCreated[^1].CommandText.Should().Be("SELECT RELEASE_LOCK(@Resource);");
            dbConn.CommandsCreated[^1].CommandTimeout.Should().Be(11);
            dbConn.CommandsCreated[^1].Transaction.Should().Be(dbTx);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction);
        }

        // Transaction release variants: scalar null & DBNull produce NO warning, 1 produces NO warning, disposed tx clears Transaction
        foreach (var txRelVal in new object?[] { 1, null, DBNull.Value })
        {
            var relConn = new FakeDbConnection { ExecuteScalarAsyncHandler = (cmd, _) => Task.FromResult<object?>(cmd.CommandText.Contains("GET_LOCK", StringComparison.Ordinal) ? 1 : txRelVal) };
            var relTx = new FakeDbTransaction(relConn);
            var relLog = new RecordingLogger<MySqlDistributedLockProvider>();
            var h = (await ((IDbTransaction)relTx).TryAcquireInTransactionAsync("my:tx-rel-ok", relLog, opts)).Value;
            await h.DisposeAsync();
            relLog.Entries.Should().NotContain(e => e.Level == LogLevel.Warning);
        }

        {
            var committedConn = new FakeDbConnection { ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1) };
            var committedTx = new FakeDbTransaction(committedConn);
            var h = (await ((IDbTransaction)committedTx).TryAcquireInTransactionAsync("my:tx-committed", logger, opts)).Value;
            committedTx.Commit(); // Connection becomes null
            await h.DisposeAsync();
            committedConn.CommandsCreated[^1].Transaction.Should().BeNull();
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("my:tx-held", logger, opts)).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        }

        using (var m = new MetricsRecorder())
        {
            var calls = 0;
            dbConn.ExecuteScalarAsyncHandler = async (_, ct) =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    await Task.Delay(550, ct);
                    return 0;
                }

                return 1;
            };
            var blk = await ((IDbTransaction)dbTx).AcquireInTransactionAsync("my:tx-blk-ok", logger, opts);
            blk.IsSuccess.Should().BeTrue();
            calls.Should().Be(2);
            dbConn.CommandsCreated[^1].CommandText.Should().Be("SELECT GET_LOCK(@Resource, @Timeout);");
            dbConn.CommandsCreated[^1].CommandTimeout.Should().Be(16); // Max(11, 1+15)
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("my:tx-blk-ok", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await blk.Value.DisposeAsync();
            dbConn.CommandsCreated[^1].CommandTimeout.Should().Be(11);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);
            (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("my:tx-blk-to", logger, opts)).Error.Should().Be(DistributedLockErrors.Timeout);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            m.Doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteScalarAsyncHandler = (_, _) => throw CreateMySqlException(1213);
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("my:tx-dl1", logger, opts)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("my:tx-dl1", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            dbConn.ExecuteScalarAsyncHandler = (_, _) => throw CreateMySqlException(1213);
            (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("my:tx-dl2", logger, opts)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("my:tx-dl2", StringComparison.Ordinal));
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts1 = new CancellationTokenSource();
            dbConn.ExecuteScalarAsyncHandler = (_, _) => { midCts1.Cancel(); throw new OperationCanceledException(midCts1.Token); };
            (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("my:tx-mid1", logger, opts, midCts1.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var m = new MetricsRecorder())
        {
            using var midCts2 = new CancellationTokenSource();
            dbConn.ExecuteScalarAsyncHandler = (_, _) => { midCts2.Cancel(); throw new OperationCanceledException(midCts2.Token); };
            (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("my:tx-mid2", logger, opts, midCts2.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            m.Longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        // Sync IDbTransaction + DbTransaction overloads + release 0 warning + release exception warning
        var syncConn = new FakeSyncConnection { State = ConnectionState.Open, ExecuteScalarHandler = _ => 1 };
        var syncTx = syncConn.BeginTransaction();
        var sTry = await syncTx.TryAcquireInTransactionAsync("my:sync-tx1", logger, opts);
        sTry.IsSuccess.Should().BeTrue();
        syncConn.CommandsCreated[^1].CommandText.Should().Be("SELECT GET_LOCK(@Resource, 0);");
        syncConn.CommandsCreated[^1].CommandTimeout.Should().Be(11);
        syncConn.ExecuteScalarHandler = _ => 0;
        await sTry.Value.DisposeAsync();
        syncConn.CommandsCreated[^1].Transaction.Should().Be(syncTx);
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("my:sync-tx1", StringComparison.Ordinal));

        syncConn.ExecuteScalarHandler = _ => 1;
        var sAcq = await syncTx.AcquireInTransactionAsync("my:sync-tx2", logger, opts);
        sAcq.IsSuccess.Should().BeTrue();
        syncConn.CommandsCreated[^1].CommandText.Should().Be("SELECT GET_LOCK(@Resource, @Timeout);");
        syncConn.CommandsCreated[^1].CommandTimeout.Should().Be(16);
        syncConn.ExecuteScalarHandler = _ => throw new InvalidOperationException("tx rel boom");
        await sAcq.Value.DisposeAsync();
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("my:sync-tx2", StringComparison.Ordinal));

        // DbTransaction 4-arg & 5-arg overloads
        dbConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(1);
        await (await dbTx.TryAcquireInTransactionAsync("my:dbtx-1", logger)).Value.DisposeAsync();
        await (await dbTx.TryAcquireInTransactionAsync("my:dbtx-2", logger, opts)).Value.DisposeAsync();
        await (await dbTx.AcquireInTransactionAsync("my:dbtx-3", logger)).Value.DisposeAsync();
        await (await dbTx.AcquireInTransactionAsync("my:dbtx-4", logger, opts)).Value.DisposeAsync();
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

    private static MySqlException CreateMySqlException(int errorCode)
    {
        foreach (var ctor in typeof(MySqlException).GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public))
        {
            var parameters = ctor.GetParameters();
            if (parameters.Length == 2 && parameters[0].ParameterType == typeof(MySqlErrorCode) && parameters[1].ParameterType == typeof(string))
                return (MySqlException)ctor.Invoke([(MySqlErrorCode)errorCode, "Simulated MySQL deadlock"]);
            if (parameters.Length == 3 && parameters[0].ParameterType == typeof(MySqlErrorCode) && parameters[1].ParameterType == typeof(string) && parameters[2].ParameterType == typeof(string))
                return (MySqlException)ctor.Invoke([(MySqlErrorCode)errorCode, "40001", "Simulated MySQL deadlock"]);
        }

        throw new InvalidOperationException("Unable to construct MySqlException.");
    }
}
