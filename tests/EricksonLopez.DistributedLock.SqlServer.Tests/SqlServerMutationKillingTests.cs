// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using FluentAssertions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace EricksonLopez.DistributedLock.SqlServer.Tests;

public sealed class SqlServerMutationKillingTests
{
    [Fact]
    public void AddSqlServerDistributedLock_NullServicesWithFactoryOrConnectionString_ThrowsArgumentNullForServices()
    {
        IServiceCollection? nullServices = null;

        Action actFactory = () => nullServices!.AddSqlServerDistributedLock((Func<System.Data.Common.DbConnection>)null!);
        actFactory.Should().Throw<ArgumentNullException>().Which.ParamName.Should().Be("services");

        Action actConnStr = () => nullServices!.AddSqlServerDistributedLock(string.Empty);
        actConnStr.Should().Throw<ArgumentNullException>().Which.ParamName.Should().Be("services");

        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSqlServerDistributedLock("Server=localhost;Database=master;");
        using var sp = services.BuildServiceProvider();
        sp.GetService<IDistributedLockProvider>().Should().BeOfType<SqlServerDistributedLockProvider>();
    }

    [Fact]
    public void SqlServerLockOptions_Defaults_HaveExpectedValues()
    {
        var options = new SqlServerLockOptions();
        options.CommandTimeoutSeconds.Should().Be(30);
        options.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(10));
        options.NormalizeCase.Should().BeFalse();
        options.RetryInterval.Should().Be(TimeSpan.FromMilliseconds(50));
        options.BackoffJitter.Should().BeTrue();
    }

    [Fact]
    public void SqlServerDistributedLockProvider_Constructors_ValidateNullsAndOptions()
    {
        var conn = new FakeDbConnection();
        var tx = new FakeDbTransaction(conn);
        var badOptions = new SqlServerLockOptions { CommandTimeoutSeconds = -1 };
        var logger = NullLogger<SqlServerDistributedLockProvider>.Instance;

        Action actTxBad = () => _ = new SqlServerDistributedLockProvider(tx, logger, badOptions);
        actTxBad.Should().Throw<ArgumentOutOfRangeException>();

        Action actConnBad = () => _ = new SqlServerDistributedLockProvider(conn, logger, badOptions);
        actConnBad.Should().Throw<ArgumentOutOfRangeException>();

        tx.Commit();
        Action actCompletedTx = () => _ = new SqlServerDistributedLockProvider(tx, logger);
        actCompletedTx.Should().Throw<ArgumentException>().WithMessage("*cannot be null*");
    }

    [Fact]
    public async Task SqlServerDistributedLockProvider_TransactionConstructorWithOptions_AppliesNormalizeCaseAndTags()
    {
        var conn = new FakeDbConnection();
        FakeDbCommand? captured = null;
        conn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            captured = cmd;
            return Task.FromResult<object?>(0);
        };

        var tx = new FakeDbTransaction(conn);
        var opts = new SqlServerLockOptions { NormalizeCase = true, CommandTimeoutSeconds = 12 };
        var logger = new RecordingLogger<SqlServerDistributedLockProvider>();
        using var metrics = new MetricsRecorder();

        var provider = new SqlServerDistributedLockProvider(tx, logger, opts);
        var result = await provider.AcquireHandleAsync("sql:MixedCase", Timeout.InfiniteTimeSpan);
        result.IsSuccess.Should().BeTrue();
        captured.Should().NotBeNull();
        captured!.Parameters["@Resource"].Value.Should().Be("SQL:MIXEDCASE");
        captured.Parameters["@LockOwner"].Value.Should().Be("Transaction");
        captured.Parameters["@LockTimeout"].Value.Should().Be(-1);
        captured.CommandTimeout.Should().Be(0);
        captured.Transaction.Should().BeSameAs(tx);

        logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("transaction", StringComparison.Ordinal));
        metrics.Longs.Should().Contain(m =>
            m.Name == "distributed_lock.acquisitions" &&
            (string?)m.Tags.GetValueOrDefault("provider") == "sqlserver" &&
            (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction &&
            (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
        metrics.Doubles.Should().Contain(m =>
            m.Name == "distributed_lock.wait_duration" &&
            (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction);

        await result.Value.DisposeAsync();
        await result.Value.DisposeAsync();

        metrics.Doubles.Should().Contain(m =>
            m.Name == "distributed_lock.hold_duration" &&
            (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction);
    }

    [Fact]
    public async Task SqlServerDistributedLockProvider_AmbientConstructor_UsesAmbientTagAndReleasesOnce()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);
        var logger = new RecordingLogger<SqlServerDistributedLockProvider>();
        using var metrics = new MetricsRecorder();

        var provider = new SqlServerDistributedLockProvider(conn, logger, new SqlServerLockOptions { CommandTimeoutSeconds = 17 });
        var result = await provider.TryAcquireHandleAsync("sql:ambient-kill");
        result.IsSuccess.Should().BeTrue();

        metrics.Longs.Should().Contain(m =>
            m.Name == "distributed_lock.acquisitions" &&
            (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient);

        await result.Value.DisposeAsync();
        await result.Value.DisposeAsync();

        var releaseCommands = conn.CommandsCreated.FindAll(c => c.CommandText.Contains("sys.sp_releaseapplock", StringComparison.Ordinal));
        releaseCommands.Should().ContainSingle();
        var releaseCmd = releaseCommands[0];
        releaseCmd.CommandText.Should().Be("EXEC @Result = sys.sp_releaseapplock @Resource = @Resource, @LockOwner = 'Session';");
        releaseCmd.CommandTimeout.Should().Be(17);
        releaseCmd.Parameters["@Result"].Direction.Should().Be(ParameterDirection.Output);
        releaseCmd.Parameters["@Result"].DbType.Should().Be(DbType.Int32);
        releaseCmd.Parameters["@Resource"].Value.Should().Be("sql:ambient-kill");

        metrics.Doubles.Should().Contain(m =>
            m.Name == "distributed_lock.hold_duration" &&
            (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient);
    }

    [Fact]
    public async Task SqlServerDistributedLockProvider_AmbientSyncConnectionAndThrowingRelease_LogsWarningAndMetrics()
    {
        var syncConn = new FakeSyncConnection
        {
            State = ConnectionState.Open,
            ExecuteScalarHandler = _ => 0,
            ExecuteNonQueryHandler = _ => throw new InvalidOperationException("sync release boom")
        };
        var logger = new RecordingLogger<SqlServerDistributedLockProvider>();
        using var metrics = new MetricsRecorder();

        var provider = new SqlServerDistributedLockProvider(syncConn, logger, new SqlServerLockOptions { CommandTimeoutSeconds = 19 });
        var result = await provider.TryAcquireHandleAsync("sql:sync-amb-throw");
        result.IsSuccess.Should().BeTrue();

        await result.Value.DisposeAsync();

        var releaseCmd = syncConn.CommandsCreated.Find(c => c.CommandText.Contains("sys.sp_releaseapplock", StringComparison.Ordinal));
        releaseCmd.Should().NotBeNull();
        releaseCmd!.CommandText.Should().Be("EXEC @Result = sys.sp_releaseapplock @Resource = @Resource, @LockOwner = 'Session';");
        releaseCmd.CommandTimeout.Should().Be(19);
        ((IDbDataParameter)releaseCmd.Parameters["@Result"]!).Direction.Should().Be(ParameterDirection.Output);
        ((IDbDataParameter)releaseCmd.Parameters["@Result"]!).DbType.Should().Be(DbType.Int32);
        ((IDbDataParameter)releaseCmd.Parameters["@Resource"]!).Value.Should().Be("sql:sync-amb-throw");

        logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("Error releasing ambient SQL Server session lock", StringComparison.Ordinal));
        metrics.Doubles.Should().Contain(m =>
            m.Name == "distributed_lock.hold_duration" &&
            (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient);
    }

    [Fact]
    public async Task SqlServerDistributedLockProvider_SyncTransaction_SetsTransactionAndReturnsHandle()
    {
        var syncConn = new FakeSyncConnection
        {
            State = ConnectionState.Open,
            ExecuteScalarHandler = _ => 0
        };
        var syncTx = syncConn.BeginTransaction();
        var provider = new SqlServerDistributedLockProvider(syncTx, NullLogger<SqlServerDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireHandleAsync("sql:sync-tx");
        result.IsSuccess.Should().BeTrue();
        syncConn.CommandsCreated.Should().ContainSingle(c => c.Transaction == syncTx);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task SqlServerDistributedLockProvider_FailureAndErrorPaths_RecordLogsAndMetrics()
    {
        var logger = new RecordingLogger<SqlServerDistributedLockProvider>();
        using var metrics = new MetricsRecorder();

        // 1. Pre-canceled token on factory
        using var canceledCts = new CancellationTokenSource();
        await canceledCts.CancelAsync();
        var connOk = new FakeDbConnection();
        var factoryProvider = new SqlServerDistributedLockProvider(() => connOk, logger, new SqlServerLockOptions { KeepaliveCadence = null });

        var preCanceled = await factoryProvider.TryAcquireHandleAsync("sql:pre-cancel", canceledCts.Token);
        preCanceled.Error.Should().Be(DistributedLockErrors.Canceled);
        metrics.Longs.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);

        // 2. Non-blocking already held (-1), blocking timeout (-1), unknown code (-999)
        var codeToReturn = -1;
        var providerCodes = new SqlServerDistributedLockProvider(() =>
        {
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(codeToReturn);
            return c;
        }, logger, new SqlServerLockOptions { KeepaliveCadence = null });

        var held = await providerCodes.TryAcquireHandleAsync("sql:held");
        held.Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
        metrics.Longs.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        metrics.Doubles.Should().Contain(m => m.Name == "distributed_lock.wait_duration" && (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);

        var timedOut = await providerCodes.TryAcquireHandleAsync("sql:timeout", TimeSpan.FromMilliseconds(20));
        timedOut.Error.Should().Be(DistributedLockErrors.Timeout);
        metrics.Longs.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
        metrics.Doubles.Should().Contain(m => m.Name == "distributed_lock.wait_duration" && (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);

        codeToReturn = -999;
        var actBadCode = () => providerCodes.TryAcquireHandleAsync("sql:bad-code");
        await actBadCode.Should().ThrowAsync<InvalidOperationException>().WithMessage("*-999*sql:bad-code*");

        // 3. Deadlock victim (1205), mid-flight cancellation, unexpected error across factory & ambient
        var factoryDeadlock = new SqlServerDistributedLockProvider(() =>
        {
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205);
            return c;
        }, logger);
        (await factoryDeadlock.TryAcquireHandleAsync("sql:dl-fac")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("deadlock victim", StringComparison.Ordinal));
        metrics.Longs.Should().Contain(m =>
            m.Name == "distributed_lock.acquisitions" &&
            (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession &&
            (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);

        using var midCts = new CancellationTokenSource();
        var factoryCancelMid = new SqlServerDistributedLockProvider(() =>
        {
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) =>
            {
                midCts.Cancel();
                throw new OperationCanceledException(midCts.Token);
            };
            return c;
        }, logger);
        (await factoryCancelMid.TryAcquireHandleAsync("sql:mid-cancel", midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        var factoryBoom = new SqlServerDistributedLockProvider(() =>
        {
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => throw new InvalidOperationException("fac boom");
            return c;
        }, logger);
        await ((Func<Task>)(() => factoryBoom.TryAcquireHandleAsync("sql:fac-boom"))).Should().ThrowAsync<InvalidOperationException>();
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("Unexpected error acquiring SQL Server session lock", StringComparison.Ordinal));
        metrics.Longs.Should().Contain(m =>
            m.Name == "distributed_lock.acquisitions" &&
            (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession &&
            (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);

        // Ambient deadlock + mid-cancel + unexpected error + ambient failure return code
        var ambientConn = new FakeDbConnection();
        ambientConn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205);
        var ambDl = new SqlServerDistributedLockProvider(ambientConn, logger);
        (await ambDl.TryAcquireHandleAsync("sql:dl-amb")).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("ambient lock request", StringComparison.Ordinal));
        metrics.Longs.Should().Contain(m =>
            m.Name == "distributed_lock.acquisitions" &&
            (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient &&
            (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);

        using var ambCts = new CancellationTokenSource();
        ambientConn.ExecuteScalarAsyncHandler = (_, _) =>
        {
            ambCts.Cancel();
            throw new OperationCanceledException(ambCts.Token);
        };
        (await ambDl.TryAcquireHandleAsync("sql:amb-mid-cancel", ambCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        ambientConn.ExecuteScalarAsyncHandler = (_, _) => throw new InvalidOperationException("amb boom");
        await ((Func<Task>)(() => ambDl.TryAcquireHandleAsync("sql:amb-boom"))).Should().ThrowAsync<InvalidOperationException>();
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("Unexpected error acquiring SQL Server ambient lock", StringComparison.Ordinal));
        metrics.Longs.Should().Contain(m =>
            m.Name == "distributed_lock.acquisitions" &&
            (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient &&
            (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);

        ambientConn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-1);
        (await ambDl.TryAcquireHandleAsync("sql:amb-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
        metrics.Doubles.Should().Contain(m =>
            m.Name == "distributed_lock.wait_duration" &&
            (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient &&
            (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
    }

    [Fact]
    public async Task SqlServerDistributedLockProvider_ChunkedTimeoutAndCommandTimeoutMath_BehavesAccurately()
    {
        var conn = new FakeDbConnection();
        var calls = 0;
        var recordedTimeouts = new List<int>();
        var recordedLockTimeouts = new List<object?>();
        conn.ExecuteScalarAsyncHandler = async (cmd, ct) =>
        {
            calls++;
            recordedTimeouts.Add(cmd.CommandTimeout);
            recordedLockTimeouts.Add(cmd.Parameters["@LockTimeout"].Value);
            if (calls == 1)
            {
                // Elapsed >= 50% of 3000ms chunk, but < 3000ms total timeout -> forces second chunk iteration
                await Task.Delay(1600, ct);
                return -1;
            }

            return 0;
        };

        var provider = new SqlServerDistributedLockProvider(
            () => conn,
            NullLogger<SqlServerDistributedLockProvider>.Instance,
            new SqlServerLockOptions { CommandTimeoutSeconds = 5, KeepaliveCadence = null });

        var res = await provider.TryAcquireHandleAsync("sql:chunk-retry", TimeSpan.FromMilliseconds(3000));
        res.IsSuccess.Should().BeTrue();
        calls.Should().Be(2);
        recordedTimeouts[0].Should().Be(18); // Max(5, Ceil(3000/1000)+15) = 18
        ((int)recordedLockTimeouts[0]!).Should().BeInRange(1, 3000);
        await res.Value.DisposeAsync();

        // TimeSpan.MaxValue caps @LockTimeout at int.MaxValue
        var maxConn = new FakeDbConnection();
        FakeDbCommand? maxCmd = null;
        maxConn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            maxCmd = cmd;
            return Task.FromResult<object?>(-1);
        };
        var maxProvider = new SqlServerDistributedLockProvider(() => maxConn, NullLogger<SqlServerDistributedLockProvider>.Instance);
        var maxRes = await maxProvider.AcquireHandleAsync("sql:max-chunk", TimeSpan.MaxValue);
        maxRes.Error.Should().Be(DistributedLockErrors.Timeout);
        maxCmd!.Parameters["@LockTimeout"].Value.Should().Be(int.MaxValue);

        var daysRes = await maxProvider.AcquireHandleAsync("sql:days-chunk", TimeSpan.FromDays(30));
        daysRes.Error.Should().Be(DistributedLockErrors.Timeout);
        maxCmd!.Parameters["@LockTimeout"].Value.Should().Be(int.MaxValue);

        // NormalizeResourceKey > 255 uses ArrayPool when UTF-8 max byte count > 256
        var longKey = new string('x', 260);
        await (await provider.TryAcquireHandleAsync(longKey)).Value.DisposeAsync();
        conn.CommandsCreated[^2].Parameters["@Resource"].Value.Should().BeOfType<string>().Which.Should().HaveLength(64);
        var unicodeKey = new string('\u00E9', 90);
        await (await provider.TryAcquireHandleAsync(unicodeKey)).Value.DisposeAsync();
        conn.CommandsCreated[^2].Parameters["@Resource"].Value.Should().Be(unicodeKey);
    }

    [Fact]
    public async Task SqlServerDistributedLockHandle_KeepaliveAndReleaseDiagnostics_LogAndEmitMetrics()
    {
        // 1. Negative commandTimeoutSeconds rejected
        Action actBadTimeout = () => _ = new SqlServerDistributedLockHandle(
            new FakeDbConnection(), "r", "r", "Session", NullLogger.Instance, commandTimeoutSeconds: -1);
        actBadTimeout.Should().Throw<ArgumentOutOfRangeException>();

        // 2. Active keepalive executes SELECT 1; then clean cancellation on DisposeAsync
        var pingConn = new FakeDbConnection();
        var pingTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pingCount = 0;
        FakeDbCommand? pingCmd = null;
        pingConn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            pingCmd = cmd;
            if (Interlocked.Increment(ref pingCount) >= 20)
            {
                // Safety fuse so runaway mutated keepalive tasks self-terminate under Stryker
                pingConn.Close();
            }

            pingTcs.TrySetResult();
            return Task.FromResult<object?>(1);
        };
        pingConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["@Result"].Value = DBNull.Value;
            return Task.FromResult(0);
        };

        var debugLogger = new RecordingLogger<SqlServerDistributedLockHandle>(debugEnabled: true);
        using var metrics = new MetricsRecorder();
        var liveHandle = new SqlServerDistributedLockHandle(
            pingConn, "sql:live-ka", "sql:live-ka", "Session", debugLogger,
            keepaliveCadence: TimeSpan.FromMilliseconds(20), commandTimeoutSeconds: 22);

        await pingTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        pingCmd.Should().NotBeNull();
        pingCmd!.CommandText.Should().Be("SELECT 1;");
        pingCmd.CommandTimeout.Should().Be(22);

        await liveHandle.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(600));
        await liveHandle.DisposeAsync();

        var relCmd = pingConn.CommandsCreated.Find(c => c.CommandText.Contains("sys.sp_releaseapplock", StringComparison.Ordinal));
        relCmd.Should().NotBeNull();
        relCmd!.Parameters["@Result"].Direction.Should().Be(ParameterDirection.Output);
        relCmd.Parameters["@Result"].DbType.Should().Be(DbType.Int32);
        debugLogger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("Released SQL Server application lock", StringComparison.Ordinal));
        debugLogger.Entries.Should().NotContain(e => e.Level == LogLevel.Warning);

        // 3. Keepalive exception cancels HandleLostToken, logs warning, emits distributed_lock.lost
        var failKaConn = new FakeDbConnection();
        var failKaTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        failKaConn.ExecuteScalarAsyncHandler = (_, _) =>
        {
            failKaTcs.TrySetResult();
            throw new InvalidOperationException("ka socket dropped");
        };
        failKaConn.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["@Result"].Value = -1; return Task.FromResult(0); };

        var warnLogger = new RecordingLogger<SqlServerDistributedLockHandle>(debugEnabled: false);
        var failHandle = new SqlServerDistributedLockHandle(
            failKaConn, "sql:fail-ka", "sql:fail-ka", "Session", warnLogger,
            keepaliveCadence: TimeSpan.FromMilliseconds(5), commandTimeoutSeconds: 10);

        await failKaTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!failHandle.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 500)
        {
            await Task.Delay(5);
        }

        failHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await failHandle.DisposeAsync();

        warnLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("keepalive failed", StringComparison.Ordinal));
        warnLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("sp_releaseapplock returned error code -1", StringComparison.Ordinal));
        warnLogger.Entries.Should().NotContain(e => e.Level == LogLevel.Debug);
        metrics.Longs.Should().Contain(m => m.Name == "distributed_lock.lost" && (string?)m.Tags.GetValueOrDefault("provider") == "sqlserver");

        // 4. Closed connection keepalive logs warning and emits distributed_lock.lost
        var closedConn = new FakeDbConnection();
        closedConn.Close();
        var closedLogger = new RecordingLogger<SqlServerDistributedLockHandle>(debugEnabled: true);
        var closedHandle = new SqlServerDistributedLockHandle(
            closedConn, "sql:closed-ka", "sql:closed-ka", "Session", closedLogger,
            keepaliveCadence: TimeSpan.FromMilliseconds(5), commandTimeoutSeconds: 10);

        sw.Restart();
        while (!closedHandle.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 500)
        {
            await Task.Delay(5);
        }

        closedHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await closedHandle.DisposeAsync();
        closedLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("no longer open", StringComparison.Ordinal));

        // 5. Release throws exception -> logs warning
        var throwRelConn = new FakeDbConnection();
        throwRelConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("release err");
        var throwRelLogger = new RecordingLogger<SqlServerDistributedLockHandle>(debugEnabled: true);
        var throwHandle = new SqlServerDistributedLockHandle(throwRelConn, "sql:throw-rel", "sql:throw-rel", "Session", throwRelLogger);
        await throwHandle.DisposeAsync();
        throwRelLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("Error releasing SQL Server application lock", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SqlServerTransactionLockExtensions_AllPaths_VerifySqlTimeoutsLogsAndMetrics()
    {
        var logger = new RecordingLogger<SqlServerDistributedLockProvider>();
        using var metrics = new MetricsRecorder();

        // Validation guards
        IDbTransaction nullTx = null!;
        await ((Func<Task>)(() => nullTx.TryAcquireInTransactionAsync("res", logger))).Should().ThrowAsync<ArgumentNullException>();
        var dbConn = new FakeDbConnection();
        var dbTx = new FakeDbTransaction(dbConn);
        await ((Func<Task>)(() => dbTx.TryAcquireInTransactionAsync("res", null!))).Should().ThrowAsync<ArgumentNullException>().Where(e => e.ParamName == "logger");
        await ((Func<Task>)(() => dbTx.TryAcquireInTransactionAsync("res", logger, new SqlServerLockOptions { CommandTimeoutSeconds = -1 }))).Should().ThrowAsync<ArgumentOutOfRangeException>();

        // Async DbTransaction non-blocking (@LockTimeout = 0, options.CommandTimeoutSeconds) vs blocking (@LockTimeout = -1, CommandTimeout = 0)
        FakeDbCommand? captured = null;
        var code = 0;
        dbConn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            captured = cmd;
            return Task.FromResult<object?>(code);
        };

        var opts = new SqlServerLockOptions { CommandTimeoutSeconds = 27 };
        var resNonBlocking = await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("tx:nb", logger, opts);
        resNonBlocking.IsSuccess.Should().BeTrue();
        captured!.CommandText.Should().Contain("@LockTimeout = 0;");
        captured.CommandTimeout.Should().Be(27);
        await resNonBlocking.Value.DisposeAsync();

        var resBlocking = await ((IDbTransaction)dbTx).AcquireInTransactionAsync("tx:blk", logger, opts);
        resBlocking.IsSuccess.Should().BeTrue();
        captured!.CommandText.Should().Contain("@LockTimeout = -1;");
        captured.CommandTimeout.Should().Be(0);
        await resBlocking.Value.DisposeAsync();

        logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("Acquired SQL Server transaction-scoped lock", StringComparison.Ordinal));
        metrics.Longs.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
        metrics.Doubles.Should().Contain(m => m.Name == "distributed_lock.wait_duration" && (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction && (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);

        // Failure return codes on non-blocking vs blocking
        code = -1;
        (await ((IDbTransaction)dbTx).TryAcquireInTransactionAsync("tx:held", logger)).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
        metrics.Longs.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        (await ((IDbTransaction)dbTx).AcquireInTransactionAsync("tx:to", logger)).Error.Should().Be(DistributedLockErrors.Timeout);
        metrics.Doubles.Should().Contain(m => m.Name == "distributed_lock.wait_duration" && (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);

        // Mid-flight cancellation in transaction extension
        using var txCts = new CancellationTokenSource();
        dbConn.ExecuteScalarAsyncHandler = (_, _) =>
        {
            txCts.Cancel();
            throw new OperationCanceledException(txCts.Token);
        };
        (await dbTx.TryAcquireInTransactionAsync("tx:mid-cancel", logger, opts, txCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        // Deadlock victim (1205) warning + metric
        dbConn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205);
        (await dbTx.TryAcquireInTransactionAsync("tx:dl", logger, opts)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("Transaction lock for resource", StringComparison.Ordinal));

        // Pure IDbTransaction (sync path) non-blocking + blocking
        var syncConn = new FakeSyncConnection { State = ConnectionState.Open, ExecuteScalarHandler = _ => 0 };
        var syncTx = syncConn.BeginTransaction();
        (await syncTx.TryAcquireInTransactionAsync("tx:sync-nb", logger, opts)).IsSuccess.Should().BeTrue();
        syncConn.CommandsCreated[^1].CommandText.Should().Contain("@LockTimeout = 0;");
        syncConn.CommandsCreated[^1].CommandTimeout.Should().Be(27);

        (await syncTx.AcquireInTransactionAsync("tx:sync-blk", logger, opts)).IsSuccess.Should().BeTrue();
        syncConn.CommandsCreated[^1].CommandText.Should().Contain("@LockTimeout = -1;");
        syncConn.CommandsCreated[^1].CommandTimeout.Should().Be(0);
    }

    [Fact]
    public async Task SqlServerDistributedLockProvider_IsolatedMetricsAndFactoryValidation_VerifyAllTagCombinations()
    {
        var logger = new RecordingLogger<SqlServerDistributedLockProvider>();

        // 1. Factory ctor validates options
        Action actBadFactoryOpts = () => _ = new SqlServerDistributedLockProvider(
            () => new FakeDbConnection(), logger, new SqlServerLockOptions { CommandTimeoutSeconds = -1 });
        actBadFactoryOpts.Should().Throw<ArgumentOutOfRangeException>();

        // 2. Completed transaction throws exact InvalidOperationException without issuing SQL
        var txConn = new FakeDbConnection();
        var tx = new FakeDbTransaction(txConn);
        var txProvider = new SqlServerDistributedLockProvider(tx, logger);
        tx.Commit();
        await FluentActions.Awaiting(() => txProvider.TryAcquireHandleAsync("sql:tx-dead"))
            .Should().ThrowAsync<InvalidOperationException>()
            .WithMessage("*The active database transaction has already been committed*");
        txConn.CommandsCreated.Should().BeEmpty();

        // 3. Factory pre-canceled emits lock_type=session, status=canceled
        using (var metrics = new MetricsRecorder())
        {
            using var preCts = new CancellationTokenSource();
            await preCts.CancelAsync();
            var fac = new SqlServerDistributedLockProvider(() => new FakeDbConnection(), logger, new SqlServerLockOptions { KeepaliveCadence = null });
            (await fac.TryAcquireHandleAsync("sql:iso-pre", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "sqlserver" &&
                (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        // 4. Factory acquired emits lock_type=session, status=acquired for acquisitions & wait_duration
        using (var metrics = new MetricsRecorder())
        {
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);
            c.ExecuteNonQueryAsyncHandler = (cmd, _) => { cmd.Parameters["@Result"].Value = 0; return Task.FromResult(0); };
            var fac = new SqlServerDistributedLockProvider(() => c, logger, new SqlServerLockOptions { KeepaliveCadence = null });
            var res = await fac.TryAcquireHandleAsync("sql:iso-ok");
            res.IsSuccess.Should().BeTrue();
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            metrics.Doubles.Should().Contain(m =>
                m.Name == "distributed_lock.wait_duration" &&
                (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await res.Value.DisposeAsync();
        }

        // 5. Factory mid-flight cancellation emits lock_type=session, status=canceled
        using (var metrics = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) =>
            {
                midCts.Cancel();
                throw new OperationCanceledException(midCts.Token);
            };
            var fac = new SqlServerDistributedLockProvider(() => c, logger);
            (await fac.TryAcquireHandleAsync("sql:iso-mid", midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeSession &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        // 6. Ambient already_held & mid-flight cancellation emit lock_type=ambient metrics
        using (var metrics = new MetricsRecorder())
        {
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-1);
            var amb = new SqlServerDistributedLockProvider(c, logger);
            (await amb.TryAcquireHandleAsync("sql:iso-amb-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        }

        using (var metrics = new MetricsRecorder())
        {
            using var ambCts = new CancellationTokenSource();
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) =>
            {
                ambCts.Cancel();
                throw new OperationCanceledException(ambCts.Token);
            };
            var amb = new SqlServerDistributedLockProvider(c, logger);
            (await amb.TryAcquireHandleAsync("sql:iso-amb-cancel", ambCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeAmbient &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        // 7. Single-dispose on transaction handle emits lock_type=transaction hold_duration
        using (var metrics = new MetricsRecorder())
        {
            var c = new FakeDbConnection();
            c.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);
            var activeTx = new FakeDbTransaction(c);
            var p = new SqlServerDistributedLockProvider(activeTx, logger);
            var h = await p.TryAcquireHandleAsync("sql:iso-tx-single");
            await h.Value.DisposeAsync();
            metrics.Doubles.Should().Contain(m =>
                m.Name == "distributed_lock.hold_duration" &&
                (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction);
        }

        // 8. Transaction extensions null logger with pre-canceled token + isolated deadlock & mid-cancel metrics
        var extConn = new FakeDbConnection();
        var extTx = new FakeDbTransaction(extConn);
        using (var preCts = new CancellationTokenSource())
        {
            await preCts.CancelAsync();
            await FluentActions.Awaiting(() => extTx.TryAcquireInTransactionAsync("sql:ext-nulllog", null!, null, preCts.Token))
                .Should().ThrowAsync<ArgumentNullException>().Where(e => e.ParamName == "logger");

            using var preMetrics = new MetricsRecorder();
            (await ((IDbTransaction)extTx).TryAcquireInTransactionAsync("sql:ext-precancel", logger, null, preCts.Token))
                .Error.Should().Be(DistributedLockErrors.Canceled);
            preMetrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var metrics = new MetricsRecorder())
        {
            extConn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205);
            (await extTx.TryAcquireInTransactionAsync("sql:ext-dl", logger)).Error.Should().Be(DistributedLockErrors.DeadlockVictim);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusDeadlockVictim);
        }

        using (var metrics = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            extConn.ExecuteScalarAsyncHandler = (_, _) =>
            {
                midCts.Cancel();
                throw new OperationCanceledException(midCts.Token);
            };
            (await extTx.TryAcquireInTransactionAsync("sql:ext-mid", logger, null, midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("lock_type") == DistributedLockMetrics.LockTypeTransaction &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }
    }

    [Fact]
    public async Task SqlServerDistributedLockProvider_TwoStageChunkedDelay_KillsLogicalAndMutation()
    {
        var conn = new FakeDbConnection();
        var calls = 0;
        conn.ExecuteScalarAsyncHandler = async (_, ct) =>
        {
            var n = Interlocked.Increment(ref calls);
            if (n == 1)
            {
                await Task.Delay(900, ct);
                return -1;
            }

            // >= 50% of remaining ~700ms so chunkElapsed < chunkMs * 0.5 is FALSE while code != -1 is TRUE
            await Task.Delay(420, ct);
            return 0;
        };

        var provider = new SqlServerDistributedLockProvider(
            () => conn,
            NullLogger<SqlServerDistributedLockProvider>.Instance,
            new SqlServerLockOptions { KeepaliveCadence = null });

        var res = await provider.TryAcquireHandleAsync("sql:two-stage-chunk", TimeSpan.FromMilliseconds(1600));
        res.IsSuccess.Should().BeTrue();
        calls.Should().Be(2);
        await res.Value.DisposeAsync();

        // When OpenAsync consumes the entire timeout budget, ExecuteChunkedGetAppLockAsync returns -1 immediately without querying SQL
        var slowOpenConn = new FakeDbConnection();
        slowOpenConn.SetState(ConnectionState.Closed);
        slowOpenConn.OpenAsyncHandler = ct => Task.Delay(250, ct);
        var slowOpenProvider = new SqlServerDistributedLockProvider(
            () => slowOpenConn,
            NullLogger<SqlServerDistributedLockProvider>.Instance,
            new SqlServerLockOptions { KeepaliveCadence = null });
        var openTimeoutRes = await slowOpenProvider.TryAcquireHandleAsync("sql:open-exhausted", TimeSpan.FromMilliseconds(120));
        openTimeoutRes.Error.Should().Be(DistributedLockErrors.Timeout);
        slowOpenConn.CommandsCreated.Should().BeEmpty();
    }

    [Fact]
    public async Task SqlServerDistributedLockHandle_KeepaliveWaitLostMetricsAndLateError_KillAllHandleMutants()
    {
        // 1. Closed connection keepalive records distributed_lock.lost in isolated recorder and breaks after 1 warning
        using (var metrics = new MetricsRecorder())
        {
            var closedConn = new FakeDbConnection();
            closedConn.Close();
            var closedLogger = new RecordingLogger<SqlServerDistributedLockHandle>();
            var lostTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var h = new SqlServerDistributedLockHandle(
                closedConn, "sql:iso-closed", "sql:iso-closed", "Session", closedLogger,
                keepaliveCadence: TimeSpan.FromMilliseconds(15), commandTimeoutSeconds: 10);
            using var reg = h.HandleLostToken.Register(() => lostTcs.TrySetResult());
            await lostTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
            await Task.Delay(80);
            await h.DisposeAsync();

            metrics.Longs.Should().Contain(m => m.Name == "distributed_lock.lost" && (string?)m.Tags.GetValueOrDefault("provider") == "sqlserver");
            closedLogger.Entries.Should().ContainSingle(e => e.Level == LogLevel.Warning && e.Message.Contains("no longer open", StringComparison.Ordinal));
        }

        // 2. Keepalive error breaks out after 1 attempt (does not continue looping)
        var failConn = new FakeDbConnection();
        var failCalls = 0;
        var failTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        failConn.ExecuteScalarAsyncHandler = (_, _) =>
        {
            Interlocked.Increment(ref failCalls);
            failTcs.TrySetResult();
            throw new InvalidOperationException("ka boom");
        };
        var failHandle = new SqlServerDistributedLockHandle(
            failConn, "sql:iso-fail-break", "sql:iso-fail-break", "Session", NullLogger.Instance,
            keepaliveCadence: TimeSpan.FromMilliseconds(15), commandTimeoutSeconds: 10);
        await failTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        await Task.Delay(80);
        failCalls.Should().Be(1);
        await failHandle.DisposeAsync();

        // 3. DisposeAsync awaits in-flight _keepaliveTask before releasing lock
        var liveConn = new FakeDbConnection();
        var kaStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowKaFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        liveConn.ExecuteScalarAsyncHandler = async (_, _) =>
        {
            kaStarted.TrySetResult();
            await allowKaFinish.Task;
            return 1;
        };
        var liveHandle = new SqlServerDistributedLockHandle(
            liveConn, "sql:iso-await-ka", "sql:iso-await-ka", "Session", NullLogger.Instance,
            keepaliveCadence: TimeSpan.FromMilliseconds(15), commandTimeoutSeconds: 10);
        await kaStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        var disposeTask = liveHandle.DisposeAsync().AsTask();
        await Task.Delay(50);
        disposeTask.IsCompleted.Should().BeFalse();
        allowKaFinish.TrySetResult();
        await disposeTask.WaitAsync(TimeSpan.FromMilliseconds(600));
        liveHandle.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        // 4. Keepalive error arriving AFTER DisposeAsync sets _isDisposed=1 does NOT cancel HandleLostToken (kills SafeCancelHandleLost guard)
        var lateConn = new FakeDbConnection();
        var lateStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lateGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lateConn.ExecuteScalarAsyncHandler = async (_, _) =>
        {
            lateStarted.TrySetResult();
            await lateGate.Task;
            throw new InvalidOperationException("late ka err");
        };
        var lateHandle = new SqlServerDistributedLockHandle(
            lateConn, "sql:iso-late", "sql:iso-late", "Session", NullLogger.Instance,
            keepaliveCadence: TimeSpan.FromMilliseconds(15), commandTimeoutSeconds: 10);
        await lateStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        var lateDispose = lateHandle.DisposeAsync().AsTask();
        await Task.Delay(30);
        lateGate.TrySetResult();
        await lateDispose.WaitAsync(TimeSpan.FromMilliseconds(600));
        lateHandle.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        // 5. Keepalive OperationCanceledException during disposal breaks cleanly without triggering HandleLostToken
        var oceConn = new FakeDbConnection();
        var oceStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var oceGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        oceConn.ExecuteScalarAsyncHandler = async (_, _) =>
        {
            oceStarted.TrySetResult();
            await oceGate.Task;
            throw new OperationCanceledException();
        };
        var oceHandle = new SqlServerDistributedLockHandle(
            oceConn, "sql:iso-oce", "sql:iso-oce", "Session", NullLogger.Instance,
            keepaliveCadence: TimeSpan.FromMilliseconds(15), commandTimeoutSeconds: 10);
        await oceStarted.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        var oceDispose = oceHandle.DisposeAsync().AsTask();
        await Task.Delay(30);
        oceGate.TrySetResult();
        await oceDispose.WaitAsync(TimeSpan.FromMilliseconds(600));
        oceHandle.HandleLostToken.IsCancellationRequested.Should().BeFalse();
    }

    private static SqlException CreateSqlException(int errorNumber)
    {
        var errorCollectionType = typeof(SqlErrorCollection);
        var errorCollection = (SqlErrorCollection)RuntimeHelpers.GetUninitializedObject(errorCollectionType);

        var errorType = typeof(SqlError);
        var ctor = errorType.GetConstructors(BindingFlags.NonPublic | BindingFlags.Instance)[0];
        var parameters = ctor.GetParameters();
        var args = new object?[parameters.Length];
        for (var i = 0; i < parameters.Length; i++)
        {
            if (parameters[i].Name?.Equals("infoNumber", StringComparison.OrdinalIgnoreCase) == true)
                args[i] = errorNumber;
            else if (parameters[i].ParameterType == typeof(string))
                args[i] = "Simulated SQL exception";
            else if (parameters[i].ParameterType == typeof(int))
                args[i] = errorNumber;
            else if (parameters[i].ParameterType == typeof(byte))
                args[i] = (byte)1;
            else if (parameters[i].ParameterType == typeof(uint))
                args[i] = 0u;
        }

        var errorInstance = ctor.Invoke(args);
        var errorsField = errorCollectionType.GetField("errors", BindingFlags.NonPublic | BindingFlags.Instance)
            ?? errorCollectionType.GetField("_errors", BindingFlags.NonPublic | BindingFlags.Instance);
        if (errorsField is not null)
        {
            var list = (System.Collections.IList?)errorsField.GetValue(errorCollection);
            if (list is null)
            {
                list = (System.Collections.IList)Activator.CreateInstance(errorsField.FieldType)!;
                errorsField.SetValue(errorCollection, list);
            }

            list.Add(errorInstance);
        }

        var createMethod = typeof(SqlException).GetMethod(
            "CreateException",
            BindingFlags.NonPublic | BindingFlags.Static,
            new[] { typeof(SqlErrorCollection), typeof(string) });
        return (SqlException)createMethod!.Invoke(null, new object?[] { errorCollection, "16.0.1000" })!;
    }

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        private readonly bool _debugEnabled;

        public RecordingLogger(bool debugEnabled = true)
        {
            _debugEnabled = debugEnabled;
        }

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
                if (inst.Meter.Name == DistributedLockMetrics.MeterName)
                {
                    l.EnableMeasurementEvents(inst);
                }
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
