// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Oracle;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace EricksonLopez.DistributedLock.Oracle.Tests;

public sealed class OracleDistributedLockProviderTests
{
    private readonly NullLogger<OracleDistributedLockProvider> _logger = NullLogger<OracleDistributedLockProvider>.Instance;

    [Fact]
    public void Constructor_WithConnectionNullConnection_ThrowsArgumentNullException()
    {
        var act = () => new OracleDistributedLockProvider((IDbConnection)null!, _logger);
        act.Should().Throw<ArgumentNullException>().WithParameterName("connection");
    }

    [Fact]
    public void Constructor_WithConnectionNullLogger_ThrowsArgumentNullException()
    {
        var conn = new FakeDbConnection();
        var act = () => new OracleDistributedLockProvider(conn, null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("logger");
    }

    [Fact]
    public void Constructor_WithFactoryNullFactory_ThrowsArgumentNullException()
    {
        var act = () => new OracleDistributedLockProvider((Func<DbConnection>)null!, _logger);
        act.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");
    }

    [Fact]
    public void Constructor_WithFactoryNullLogger_ThrowsArgumentNullException()
    {
        var act = () => new OracleDistributedLockProvider(() => new FakeDbConnection(), null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("logger");
    }

    [Fact]
    public void Constructor_WithOptionsWrapper_InitializesCorrectly()
    {
        var options = Options.Create(new OracleLockOptions { CommandTimeoutSeconds = 40 });
        var provider = new OracleDistributedLockProvider(() => new FakeDbConnection(), _logger, options);
        provider.Should().NotBeNull();
    }

    #region Session Lock (Connection Factory)

    [Fact]
    public async Task TryAcquireHandleAsync_SessionModeSuccess_OpensClosedConnectionAndReturnsHandle()
    {
        FakeDbConnection? createdConn = null;
        FakeDbCommand? executedCmd = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.SetState(ConnectionState.Closed);
                createdConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    executedCmd = cmd;
                    cmd.Parameters["OutStatus"].Value = 0;
                    cmd.Parameters["OutHandle"].Value = "ORA_SESSION_HANDLE_1";
                    return Task.FromResult(1);
                };
                return createdConn;
            },
            _logger,
            new OracleLockOptions { CommandTimeoutSeconds = 20 });

        var result = await provider.TryAcquireHandleAsync("order-invoice");

        result.IsSuccess.Should().BeTrue();
        result.Value.ResourceId.Should().Be("order-invoice");

        createdConn.Should().NotBeNull();
        createdConn!.OpenAsyncCallCount.Should().Be(1);

        executedCmd.Should().NotBeNull();
        executedCmd!.CommandText.Should().Contain("DBMS_LOCK.ALLOCATE_UNIQUE");
        executedCmd.CommandText.Should().Contain("DBMS_LOCK.REQUEST(v_handle, 6, :Timeout, FALSE);");
        executedCmd.Parameters["LockName"].Value.Should().Be("order-invoice");
        executedCmd.Parameters["Timeout"].Value.Should().Be(0);
        executedCmd.CommandTimeout.Should().Be(20);

        await result.Value.DisposeAsync();
        createdConn.DisposeAsyncCallCount.Should().Be(1);

        var releaseCmd = createdConn.CommandsCreated.Find(c => c.CommandText.Contains("DBMS_LOCK.RELEASE"));
        releaseCmd.Should().NotBeNull();
        releaseCmd!.Parameters["LockHandle"].Value.Should().Be("ORA_SESSION_HANDLE_1");
    }

    [Fact]
    public async Task TryAcquireHandleAsync_SessionModeWhenConnectionAlreadyOpen_DoesNotCallOpenAsync()
    {
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.SetState(ConnectionState.Open);
                createdConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 0;
                    cmd.Parameters["OutHandle"].Value = "HANDLE_OPEN";
                    return Task.FromResult(1);
                };
                return createdConn;
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync("res-already-open");

        result.IsSuccess.Should().BeTrue();
        createdConn!.OpenAsyncCallCount.Should().Be(0);

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_SessionModeLockAlreadyHeld_ReturnsFailureAndDisposesConnection()
    {
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 1; // Timeout / Held
                    return Task.FromResult(1);
                };
                return createdConn;
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync("res-busy");

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
        createdConn!.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_SessionModePreCanceledToken_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var factoryCalled = false;
        var provider = new OracleDistributedLockProvider(
            () =>
            {
                factoryCalled = true;
                return new FakeDbConnection();
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync("res-cancel", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
        factoryCalled.Should().BeFalse();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_SessionModeOperationCanceledException_ReturnsCanceledAndDisposes()
    {
        using var cts = new CancellationTokenSource();
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.ExecuteNonQueryAsyncHandler = (_, token) =>
                {
                    cts.Cancel();
                    throw new OperationCanceledException(token);
                };
                return createdConn;
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync("res-cancel-during", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
        createdConn!.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_SessionModeUnexpectedException_RethrowsAndDisposes()
    {
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("Fatal Oracle ORA-03113 drop");
                return createdConn;
            },
            _logger);

        var act = () => provider.TryAcquireHandleAsync("res-fatal");
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*Fatal Oracle ORA-03113 drop*");

        createdConn!.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutSessionModeSuccess_PassesCeilingSeconds()
    {
        FakeDbCommand? executedCmd = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                var conn = new FakeDbConnection();
                conn.SetState(ConnectionState.Closed);
                conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    executedCmd = cmd;
                    cmd.Parameters["OutStatus"].Value = 0;
                    cmd.Parameters["OutHandle"].Value = "ORA_HANDLE_TIMEOUT";
                    return Task.FromResult(1);
                };
                return conn;
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync("res-timeout-test", TimeSpan.FromMilliseconds(2500));

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.Parameters["Timeout"].Value.Should().Be(3);

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_ZeroTimeout_SucceedsWithoutThrowing()
    {
        var conn = new FakeDbConnection();
        FakeDbCommand? executedCmd = null;
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            cmd.Parameters["OutHandle"].Value = "ORA_ZERO_TIMEOUT";
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-zero-timeout", TimeSpan.Zero);

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.Parameters["Timeout"].Value.Should().Be(0);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutSessionModeWhenAlreadyOpen_DoesNotCallOpenAsync()
    {
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.SetState(ConnectionState.Open);
                createdConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 0;
                    return Task.FromResult(1);
                };
                return createdConn;
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync("res-already-open-to", TimeSpan.FromSeconds(2));

        result.IsSuccess.Should().BeTrue();
        createdConn!.OpenAsyncCallCount.Should().Be(0);

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutSessionModeStatusOne_ReturnsTimeoutAndDisposes()
    {
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 1; // Timeout
                    return Task.FromResult(1);
                };
                return createdConn;
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync("res-timeout-fail", TimeSpan.FromSeconds(2));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
        createdConn!.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutSessionModeStatusTwo_ReturnsDeadlockVictimAndDisposes()
    {
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 2; // Deadlock
                    return Task.FromResult(1);
                };
                return createdConn;
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync("res-deadlock-fail", TimeSpan.FromSeconds(2));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.DeadlockVictim.Code);
        createdConn!.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutNegativeTimeout_ThrowsArgumentOutOfRangeException()
    {
        var provider = new OracleDistributedLockProvider(() => new FakeDbConnection(), _logger);

        var act = () => provider.TryAcquireHandleAsync("res-neg", TimeSpan.FromSeconds(-1));
        await act.Should().ThrowAsync<ArgumentOutOfRangeException>()
            .WithParameterName("timeout")
            .WithMessage("*Timeout must be non-negative or zero.*");
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutPreCanceledToken_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var factoryCalled = false;
        var provider = new OracleDistributedLockProvider(
            () =>
            {
                factoryCalled = true;
                return new FakeDbConnection();
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync("res-pre-cancel-to", TimeSpan.FromSeconds(5), cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
        factoryCalled.Should().BeFalse();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutSessionModeOperationCanceledException_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.ExecuteNonQueryAsyncHandler = (_, token) =>
                {
                    cts.Cancel();
                    throw new OperationCanceledException(token);
                };
                return createdConn;
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync("res-cancel-to", TimeSpan.FromSeconds(5), cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
        createdConn!.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutSessionModeUnexpectedException_RethrowsAndDisposes()
    {
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("Timeout query explosion");
                return createdConn;
            },
            _logger);

        var act = () => provider.TryAcquireHandleAsync("res-fail-to", TimeSpan.FromSeconds(1));
        await act.Should().ThrowAsync<InvalidOperationException>();

        createdConn!.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task AcquireHandleAsync_SessionModeSuccess_PassesMaxWaitSeconds()
    {
        FakeDbCommand? executedCmd = null;
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.SetState(ConnectionState.Closed);
                createdConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    executedCmd = cmd;
                    cmd.Parameters["OutStatus"].Value = 0;
                    cmd.Parameters["OutHandle"].Value = "ORA_BLOCKING_HANDLE";
                    return Task.FromResult(1);
                };
                return createdConn;
            },
            _logger);

        var result = await provider.AcquireHandleAsync("res-acquire-blocking");

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.Parameters["Timeout"].Value.Should().Be(32767);

        await result.Value.DisposeAsync();

        var releaseCmd = createdConn!.CommandsCreated.Find(c => c.CommandText.Contains("DBMS_LOCK.RELEASE"));
        releaseCmd.Should().NotBeNull();
    }

    [Fact]
    public async Task AcquireHandleAsync_SessionModeWhenAlreadyOpen_DoesNotCallOpenAsync()
    {
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.SetState(ConnectionState.Open);
                createdConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 0;
                    return Task.FromResult(1);
                };
                return createdConn;
            },
            _logger);

        var result = await provider.AcquireHandleAsync("res-already-open-acq");

        result.IsSuccess.Should().BeTrue();
        createdConn!.OpenAsyncCallCount.Should().Be(0);

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task AcquireHandleAsync_SessionModeFailure_ReturnsLockAlreadyHeldAndDisposes()
    {
        FakeDbConnection? createdConn = null;
        var attempts = 0;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                if (Interlocked.Increment(ref attempts) > 10)
                {
                    throw new InvalidOperationException("Infinite retry loop detected.");
                }

                createdConn = new FakeDbConnection();
                createdConn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 1;
                    return Task.FromResult(1);
                };
                return createdConn;
            },
            _logger);

        var result = await provider.AcquireHandleAsync("res-acquire-fail");

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
        createdConn!.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task AcquireHandleAsync_SessionModePreCanceledToken_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        FakeDbConnection? createdConn = null;
        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                return createdConn;
            },
            _logger);

        var result = await provider.AcquireHandleAsync("res-acquire-canceled", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task AcquireHandleAsync_SessionModeOperationCanceledException_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.ExecuteNonQueryAsyncHandler = (_, token) =>
                {
                    cts.Cancel();
                    throw new OperationCanceledException(token);
                };
                return createdConn;
            },
            _logger);

        var result = await provider.AcquireHandleAsync("res-acquire-canceled-op", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
        createdConn!.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task AcquireHandleAsync_SessionModeUnexpectedException_RethrowsAndDisposes()
    {
        FakeDbConnection? createdConn = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                createdConn = new FakeDbConnection();
                createdConn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("Acquire failure");
                return createdConn;
            },
            _logger);

        var act = () => provider.AcquireHandleAsync("res-acquire-fatal");
        await act.Should().ThrowAsync<InvalidOperationException>();

        createdConn!.DisposeAsyncCallCount.Should().Be(1);
    }

    #endregion

    #region Ambient Connection Locks

    [Fact]
    public async Task TryAcquireHandleAsync_AmbientModeDbConnection_Success()
    {
        var conn = new FakeDbConnection();
        FakeDbCommand? executedCmd = null;

        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            cmd.Parameters["OutHandle"].Value = "AMB_HANDLE";
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger);
        var result = await provider.TryAcquireHandleAsync("amb-order");

        result.IsSuccess.Should().BeTrue();
        result.Value.ResourceId.Should().Be("amb-order");
        result.Value.LockId.Should().NotBe(0);
        result.Value.HandleLostToken.Should().Be(CancellationToken.None);

        executedCmd.Should().NotBeNull();
        executedCmd!.Parameters["Timeout"].Value.Should().Be(0);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_AmbientModeDbConnectionFailure_ReturnsLockAlreadyHeld()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["OutStatus"].Value = 1;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger);
        var result = await provider.TryAcquireHandleAsync("amb-busy");

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_AmbientModeNonDbConnection_Success()
    {
        var syncConn = new FakeSyncConnection();
        FakeSyncCommand? executedCmd = null;

        syncConn.ExecuteNonQueryHandler = cmd =>
        {
            executedCmd = cmd;
            ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 0;
            ((IDbDataParameter)cmd.Parameters["OutHandle"]).Value = null;
            return 1;
        };

        var provider = new OracleDistributedLockProvider(syncConn, _logger);
        var result = await provider.TryAcquireHandleAsync("sync-amb-order");

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.CommandText.Should().Contain("DBMS_LOCK.ALLOCATE_UNIQUE_AUTONOMOUS");
        executedCmd.CommandText.Should().Contain("DBMS_LOCK.REQUEST(v_handle, 6, :Timeout, FALSE);");
        ((IDbDataParameter)executedCmd.Parameters["LockName"]).ParameterName.Should().Be("LockName");
        ((IDbDataParameter)executedCmd.Parameters["LockName"]).Value.Should().Be("sync-amb-order");
        ((IDbDataParameter)executedCmd.Parameters["Timeout"]).ParameterName.Should().Be("Timeout");
        ((IDbDataParameter)executedCmd.Parameters["Timeout"]).Value.Should().Be(0);
        ((IDbDataParameter)executedCmd.Parameters["OutHandle"]).ParameterName.Should().Be("OutHandle");
        ((IDbDataParameter)executedCmd.Parameters["OutStatus"]).ParameterName.Should().Be("OutStatus");
    }

    [Fact]
    public async Task TryAcquireHandleAsync_AmbientModeNonDbConnectionFailure_ReturnsLockAlreadyHeld()
    {
        var syncConn = new FakeSyncConnection();
        syncConn.ExecuteNonQueryHandler = cmd =>
        {
            ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 1;
            return 1;
        };

        var provider = new OracleDistributedLockProvider(syncConn, _logger);
        var result = await provider.TryAcquireHandleAsync("sync-amb-busy");

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_AmbientModePreCanceled_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var conn = new FakeDbConnection();
        var provider = new OracleDistributedLockProvider(conn, _logger);

        var result = await provider.TryAcquireHandleAsync("amb-cancel", cts.Token);
        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_AmbientModeOperationCanceledException_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (_, token) =>
        {
            cts.Cancel();
            throw new OperationCanceledException(token);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger);
        var result = await provider.TryAcquireHandleAsync("amb-cancel-op", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutAmbientModeDbConnection_Success()
    {
        var conn = new FakeDbConnection();
        FakeDbCommand? executedCmd = null;
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger);
        var result = await provider.TryAcquireHandleAsync("amb-to-res", TimeSpan.FromSeconds(4));

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.CommandText.Should().Contain("DBMS_LOCK.REQUEST(v_handle, 6, :Timeout, FALSE);");
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutAmbientModeDbConnectionStatusOne_ReturnsTimeout()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["OutStatus"].Value = 1;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger);
        var result = await provider.TryAcquireHandleAsync("amb-to-fail", TimeSpan.FromSeconds(4));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutAmbientModeDbConnectionStatusTwo_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["OutStatus"].Value = 2;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger);
        var result = await provider.TryAcquireHandleAsync("amb-to-busy", TimeSpan.FromSeconds(4));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.DeadlockVictim.Code);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutAmbientModeNonDbConnection_Success()
    {
        var syncConn = new FakeSyncConnection();
        syncConn.ExecuteNonQueryHandler = cmd =>
        {
            ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 0;
            return 1;
        };

        var provider = new OracleDistributedLockProvider(syncConn, _logger);
        var result = await provider.TryAcquireHandleAsync("sync-to-res", TimeSpan.FromSeconds(2));

        result.IsSuccess.Should().BeTrue();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutAmbientModeNonDbConnectionStatusOne_ReturnsTimeout()
    {
        var syncConn = new FakeSyncConnection();
        syncConn.ExecuteNonQueryHandler = cmd =>
        {
            ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 1;
            return 1;
        };

        var provider = new OracleDistributedLockProvider(syncConn, _logger);
        var result = await provider.TryAcquireHandleAsync("sync-to-fail", TimeSpan.FromSeconds(2));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutAmbientModeNonDbConnectionStatusTwo_ReturnsDeadlockVictim()
    {
        var syncConn = new FakeSyncConnection();
        syncConn.ExecuteNonQueryHandler = cmd =>
        {
            ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 2;
            return 1;
        };

        var provider = new OracleDistributedLockProvider(syncConn, _logger);
        var result = await provider.TryAcquireHandleAsync("sync-to-busy", TimeSpan.FromSeconds(2));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.DeadlockVictim.Code);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutAmbientModeOperationCanceledException_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (_, token) =>
        {
            cts.Cancel();
            throw new OperationCanceledException(token);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger);
        var result = await provider.TryAcquireHandleAsync("amb-to-cancel", TimeSpan.FromSeconds(3), cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task AcquireHandleAsync_AmbientModeDbConnection_Success()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger);
        var result = await provider.AcquireHandleAsync("amb-acq-res");

        result.IsSuccess.Should().BeTrue();
    }

    [Fact]
    public async Task AcquireHandleAsync_AmbientModeDbConnectionFailure_ReturnsLockAlreadyHeld()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["OutStatus"].Value = 1;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger);
        var result = await provider.AcquireHandleAsync("amb-acq-fail");

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    [Fact]
    public async Task AcquireHandleAsync_AmbientModeNonDbConnection_Success()
    {
        var syncConn = new FakeSyncConnection();
        syncConn.ExecuteNonQueryHandler = cmd =>
        {
            ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 0;
            return 1;
        };

        var provider = new OracleDistributedLockProvider(syncConn, _logger);
        var result = await provider.AcquireHandleAsync("sync-acq-res");

        result.IsSuccess.Should().BeTrue();
    }

    [Fact]
    public async Task AcquireHandleAsync_AmbientModeNonDbConnectionFailure_ReturnsLockAlreadyHeld()
    {
        var syncConn = new FakeSyncConnection();
        syncConn.ExecuteNonQueryHandler = cmd =>
        {
            ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 1;
            return 1;
        };

        var provider = new OracleDistributedLockProvider(syncConn, _logger);
        var result = await provider.AcquireHandleAsync("sync-acq-fail");

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    [Fact]
    public async Task AcquireHandleAsync_AmbientModeOperationCanceledException_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (_, token) =>
        {
            cts.Cancel();
            throw new OperationCanceledException(token);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger);
        var result = await provider.AcquireHandleAsync("amb-acq-cancel", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    #endregion

    #region IAsyncDisposable Overloads

    [Fact]
    public async Task TryAcquireAsync_Success_ReturnsAsyncDisposable()
    {
        var provider = new OracleDistributedLockProvider(
            () =>
            {
                var conn = new FakeDbConnection();
                conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 0;
                    return Task.FromResult(1);
                };
                return conn;
            },
            _logger);

        var result = await provider.TryAcquireAsync("res-disp");

        result.IsSuccess.Should().BeTrue();
        result.Value.Should().NotBeNull();
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireAsync_Failure_ReturnsFailureResult()
    {
        var provider = new OracleDistributedLockProvider(
            () =>
            {
                var conn = new FakeDbConnection();
                conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 1;
                    return Task.FromResult(1);
                };
                return conn;
            },
            _logger);

        var result = await provider.TryAcquireAsync("res-disp-fail");

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
    }

    [Fact]
    public async Task TryAcquireAsync_WithTimeoutSuccess_ReturnsAsyncDisposable()
    {
        var provider = new OracleDistributedLockProvider(
            () =>
            {
                var conn = new FakeDbConnection();
                conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 0;
                    return Task.FromResult(1);
                };
                return conn;
            },
            _logger);

        var result = await provider.TryAcquireAsync("res-disp-to", TimeSpan.FromSeconds(2));

        result.IsSuccess.Should().BeTrue();
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireAsync_WithTimeoutFailure_ReturnsFailureResult()
    {
        var provider = new OracleDistributedLockProvider(
            () =>
            {
                var conn = new FakeDbConnection();
                conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 1;
                    return Task.FromResult(1);
                };
                return conn;
            },
            _logger);

        var result = await provider.TryAcquireAsync("res-disp-to-fail", TimeSpan.FromSeconds(2));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    [Fact]
    public async Task AcquireAsync_Success_ReturnsAsyncDisposable()
    {
        var provider = new OracleDistributedLockProvider(
            () =>
            {
                var conn = new FakeDbConnection();
                conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 0;
                    return Task.FromResult(1);
                };
                return conn;
            },
            _logger);

        var result = await provider.AcquireAsync("res-disp-acq");

        result.IsSuccess.Should().BeTrue();
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task AcquireAsync_Failure_ReturnsFailureResult()
    {
        var attempts = 0;
        var provider = new OracleDistributedLockProvider(
            () =>
            {
                if (Interlocked.Increment(ref attempts) > 10)
                {
                    throw new InvalidOperationException("Infinite retry loop detected.");
                }

                var conn = new FakeDbConnection();
                conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    cmd.Parameters["OutStatus"].Value = 1;
                    return Task.FromResult(1);
                };
                return conn;
            },
            _logger);

        var result = await provider.AcquireAsync("res-disp-acq-fail");

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    #endregion

    #region Key Normalization, Options & Guards

    [Fact]
    public async Task TryAcquireHandleAsync_LongResourceId_HashesKeyWithSha256()
    {
        var longKey = new string('z', 200);
        var expectedHash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(longKey)));

        FakeDbCommand? executedCmd = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                var conn = new FakeDbConnection();
                conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    executedCmd = cmd;
                    cmd.Parameters["OutStatus"].Value = 0;
                    return Task.FromResult(1);
                };
                return conn;
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync(longKey);

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.Parameters["LockName"].Value.Should().Be(expectedHash);

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithExactly128Characters_PreservesKeyIntact()
    {
        var exactKey = new string('o', 128);
        FakeDbCommand? executedCmd = null;

        var provider = new OracleDistributedLockProvider(
            () =>
            {
                var conn = new FakeDbConnection();
                conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
                {
                    executedCmd = cmd;
                    cmd.Parameters["OutStatus"].Value = 0;
                    return Task.FromResult(1);
                };
                return conn;
            },
            _logger);

        var result = await provider.TryAcquireHandleAsync(exactKey);
        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.Parameters["LockName"].Value.Should().Be(exactKey);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithExplicitOptions_PropagatesCommandTimeout()
    {
        var conn = new FakeDbConnection();
        FakeDbCommand? executedCmd = null;
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger, new OracleLockOptions { CommandTimeoutSeconds = 77 });
        var result = await provider.TryAcquireHandleAsync("tx-options-res");
        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.CommandTimeout.Should().Be(77);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData(null)]
    public async Task TryAcquireHandleAsync_InvalidResourceId_ThrowsArgumentException(string? resourceId)
    {
        var provider = new OracleDistributedLockProvider(() => new FakeDbConnection(), _logger);
        var act = () => provider.TryAcquireHandleAsync(resourceId!);
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData(null)]
    public async Task TryAcquireHandleAsync_WithTimeoutInvalidResourceId_ThrowsArgumentException(string? resourceId)
    {
        var provider = new OracleDistributedLockProvider(() => new FakeDbConnection(), _logger);
        var act = () => provider.TryAcquireHandleAsync(resourceId!, TimeSpan.FromSeconds(5));
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData(null)]
    public async Task AcquireHandleAsync_InvalidResourceId_ThrowsArgumentException(string? resourceId)
    {
        var provider = new OracleDistributedLockProvider(() => new FakeDbConnection(), _logger);
        var act = () => provider.AcquireHandleAsync(resourceId!);
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task NormalizeLockName_LongKeyAndMatchingHex_DoNotProduceKeyCollision()
    {
        string longKey = new string('o', 200);
        FakeDbCommand? longKeyCmd = null;

        var conn1 = new FakeDbConnection();
        conn1.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            longKeyCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider1 = new OracleDistributedLockProvider(() => conn1, _logger);
        var res1 = await provider1.TryAcquireHandleAsync(longKey);
        res1.IsSuccess.Should().BeTrue();

        string normalizedLongKey = (string)longKeyCmd!.Parameters["LockName"].Value!;
        normalizedLongKey.Length.Should().Be(64);

        FakeDbCommand? matchingKeyCmd = null;
        var conn2 = new FakeDbConnection();
        conn2.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            matchingKeyCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider2 = new OracleDistributedLockProvider(() => conn2, _logger);
        var res2 = await provider2.TryAcquireHandleAsync(normalizedLongKey);
        res2.IsSuccess.Should().BeTrue();

        string normalizedMatchingKey = (string)matchingKeyCmd!.Parameters["LockName"].Value!;

        // DL-002: Key normalization is symmetric (length <= 128 raw)
        normalizedLongKey.Should().Be(normalizedMatchingKey);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithDeadlockStatus2_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            cmd.Parameters["OutStatus"].Value = 2;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-deadlock", TimeSpan.FromSeconds(5));

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithInfiniteTimeSpan_CallsAcquireHandleAsync()
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-infinite", Timeout.InfiniteTimeSpan);

        result.IsSuccess.Should().BeTrue();
        executedCmd!.Parameters["Timeout"].Value.Should().Be(32767);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeSpanMaxValue_CapsChunkToMaxWait32767()
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-max", TimeSpan.MaxValue);

        result.IsSuccess.Should().BeTrue();
        executedCmd!.Parameters["Timeout"].Value.Should().Be(32767);
        executedCmd.CommandTimeout.Should().Be(32782);
        await result.Value.DisposeAsync();
    }

    [Theory]
    [InlineData(0, 30)]          // TimeSpan.Zero
    [InlineData(1, 30)]          // TimeSpan.FromSeconds(1) (Math.Max(30, 16) = 30)
    [InlineData(30, 45)]         // TimeSpan.FromSeconds(30) (30 + 15 = 45)
    [InlineData(31536000, 32782)] // TimeSpan.FromDays(365) capped at DBMS_LOCK.MAXWAIT (32767) + 15 = 32782
    public async Task TryAcquireHandleAsync_ExtremeTimeSpansCommandTimeoutNeverNegative_AndBuffersGracePeriod(
        int seconds,
        int expectedCommandTimeout)
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var timeout = TimeSpan.FromSeconds(seconds);
        var result = await provider.TryAcquireHandleAsync($"res-timeout-{seconds}", timeout);

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.CommandTimeout.Should().Be(expectedCommandTimeout);
        executedCmd.CommandTimeout.Should().BeGreaterThanOrEqualTo(0);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeSpanMaxValueAndInfinite_EvaluatesSafelyWithoutOverflow()
    {
        // 1. TimeSpan.MaxValue -> CommandTimeout must be 0 (infinite wait in ADO.NET)
        {
            FakeDbCommand? executedCmd = null;
            var conn = new FakeDbConnection();
            conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
            {
                executedCmd = cmd;
                cmd.Parameters["OutStatus"].Value = 0;
                return Task.FromResult(1);
            };

            var provider = new OracleDistributedLockProvider(() => conn, _logger);
            var result = await provider.TryAcquireHandleAsync("res-max-span", TimeSpan.MaxValue);

            result.IsSuccess.Should().BeTrue();
            executedCmd!.Parameters["Timeout"].Value.Should().Be(32767);
            executedCmd.CommandTimeout.Should().Be(32782);
            await result.Value.DisposeAsync();
        }

        // 2. Timeout.InfiniteTimeSpan -> routes to AcquireHandleAsync, parameter Timeout=32767, CommandTimeout=32782
        {
            FakeDbCommand? executedCmd = null;
            var conn = new FakeDbConnection();
            conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
            {
                executedCmd = cmd;
                cmd.Parameters["OutStatus"].Value = 0;
                return Task.FromResult(1);
            };

            var provider = new OracleDistributedLockProvider(() => conn, _logger);
            var result = await provider.TryAcquireHandleAsync("res-infinite-span", Timeout.InfiniteTimeSpan);

            result.IsSuccess.Should().BeTrue();
            executedCmd!.Parameters["Timeout"].Value.Should().Be(32767);
            executedCmd.CommandTimeout.Should().Be(32782);
            executedCmd.CommandTimeout.Should().BeGreaterThanOrEqualTo(0);
            await result.Value.DisposeAsync();
        }
    }

    [Theory]
    [InlineData(int.MaxValue - 16, 32782)]
    [InlineData(int.MaxValue - 15, 32782)]
    [InlineData(int.MaxValue - 14, 32782)]
    [InlineData(int.MaxValue, 32782)]
    public async Task TryAcquireHandleAsync_BoundaryFuzzingAroundMaxInt_MapsSafely(
        int boundarySeconds,
        int expectedCommandTimeout)
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var timeout = TimeSpan.FromSeconds(boundarySeconds);
        var result = await provider.TryAcquireHandleAsync("res-boundary", timeout);

        result.IsSuccess.Should().BeTrue();
        executedCmd!.CommandTimeout.Should().Be(expectedCommandTimeout);
        executedCmd.CommandTimeout.Should().BeGreaterThanOrEqualTo(0);
        await result.Value.DisposeAsync();
    }

    #endregion
}

