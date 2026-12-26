// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.PostgreSql;
using EricksonLopez.Result;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;

namespace EricksonLopez.DistributedLock.PostgreSql.Tests;

[Trait("Category", "EmpiricalChallenge")]
public sealed class PostgreSqlEmpiricalChallengeTests
{
    private sealed class CustomDbException(string message, string? sqlState = null) : DbException(message)
    {
        public override string? SqlState => sqlState;
    }

    #region DL-009: Transaction Enforcement & Transaction Binding Challenges

    [Fact]
    public void DL009Constructor_NullTransaction_ThrowsArgumentNullException()
    {
        var act = () => new PostgresDistributedLockProvider((IDbTransaction)null!, NullLogger<PostgresDistributedLockProvider>.Instance);
        act.Should().Throw<ArgumentNullException>().WithParameterName("transaction");
    }

    [Fact]
    public void DL009Constructor_TransactionWithNullConnection_ThrowsArgumentException()
    {
        var tran = Substitute.For<IDbTransaction>();
        tran.Connection.Returns((IDbConnection)null!);
        var act = () => new PostgresDistributedLockProvider(tran, NullLogger<PostgresDistributedLockProvider>.Instance);
        act.Should().Throw<ArgumentException>().WithParameterName("transaction")
            .WithMessage("*transaction connection is null or closed*");
    }

    [Fact]
    public async Task DL009Extensions_TryAcquireInTransactionAsyncNullTransaction_ThrowsArgumentNullException()
    {
        var act = () => ((IDbTransaction)null!).TryAcquireInTransactionAsync("res-null", NullLogger.Instance);
        await act.Should().ThrowAsync<ArgumentNullException>().WithParameterName("transaction");
    }

    [Fact]
    public async Task DL009Extensions_AcquireInTransactionAsyncNullTransaction_ThrowsArgumentNullException()
    {
        var act = () => ((IDbTransaction)null!).AcquireInTransactionAsync("res-null", NullLogger.Instance);
        await act.Should().ThrowAsync<ArgumentNullException>().WithParameterName("transaction");
    }

    [Fact]
    public async Task DL009Extensions_TryAcquireInTransactionAsyncTransactionWithNullConnection_ThrowsInvalidOperationException()
    {
        var tran = Substitute.For<IDbTransaction>();
        tran.Connection.Returns((IDbConnection)null!);
        var act = () => tran.TryAcquireInTransactionAsync("res-null-conn", NullLogger.Instance);
        await act.Should().ThrowAsync<InvalidOperationException>()
            .WithMessage("*transaction connection is null or closed*");
    }

    [Fact]
    public async Task DL009Extensions_AcquireInTransactionAsyncTransactionWithNullConnection_ThrowsInvalidOperationException()
    {
        var tran = Substitute.For<IDbTransaction>();
        tran.Connection.Returns((IDbConnection)null!);
        var act = () => tran.AcquireInTransactionAsync("res-null-conn", NullLogger.Instance);
        await act.Should().ThrowAsync<InvalidOperationException>()
            .WithMessage("*transaction connection is null or closed*");
    }

    [Fact]
    public async Task DL009ExecuteTryAdvisoryLockAsync_DbTransaction_ExplicitlyBindsCmdTransaction()
    {
        var connection = new FakeDbConnection();
        var transaction = new FakeDbTransaction(connection);
        DbTransaction? boundTransaction = null;

        connection.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            boundTransaction = cmd.Transaction;
            return Task.FromResult<object?>(true);
        };

        var provider = new PostgresDistributedLockProvider(transaction, NullLogger<PostgresDistributedLockProvider>.Instance);
        var result = await provider.TryAcquireAsync("orders:tran-bind-check");

        result.IsSuccess.Should().BeTrue();
        boundTransaction.Should().BeSameAs(transaction, "cmd.Transaction must be bound to the active DbTransaction");
    }

    [Fact]
    public async Task DL009ExecuteBlockingAdvisoryLockAsync_DbTransaction_ExplicitlyBindsCmdTransaction()
    {
        var connection = new FakeDbConnection();
        var transaction = new FakeDbTransaction(connection);
        DbTransaction? boundTransaction = null;

        connection.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            boundTransaction = cmd.Transaction;
            return Task.FromResult(1);
        };

        var provider = new PostgresDistributedLockProvider(transaction, NullLogger<PostgresDistributedLockProvider>.Instance);
        var result = await provider.AcquireAsync("orders:tran-bind-blocking");

        result.IsSuccess.Should().BeTrue();
        boundTransaction.Should().BeSameAs(transaction, "cmd.Transaction must be bound to the active DbTransaction in blocking calls");
    }

    [Fact]
    public async Task DL009SyncTransaction_ExplicitlyBindsSyncCmdTransaction_AcrossTryAndAcquire()
    {
        var syncConn = new FakeSyncConnection();
        var syncTran = new FakeSyncTransaction(syncConn);
        IDbTransaction? tryBoundTran = null;
        IDbTransaction? acquireBoundTran = null;

        syncConn.ExecuteScalarHandler = cmd =>
        {
            tryBoundTran = cmd.Transaction;
            return true;
        };

        syncConn.ExecuteNonQueryHandler = cmd =>
        {
            acquireBoundTran = cmd.Transaction;
            return 1;
        };

        var provider = new PostgresDistributedLockProvider(syncTran, NullLogger<PostgresDistributedLockProvider>.Instance);

        var tryResult = await provider.TryAcquireAsync("orders:sync-try");
        tryResult.IsSuccess.Should().BeTrue();
        tryBoundTran.Should().BeSameAs(syncTran, "syncCmd.Transaction must be bound to the IDbTransaction for TryAcquire");

        var acquireResult = await provider.AcquireAsync("orders:sync-acquire");
        acquireResult.IsSuccess.Should().BeTrue();
        acquireBoundTran.Should().BeSameAs(syncTran, "syncCmd.Transaction must be bound to the IDbTransaction for Acquire");
    }

    [Fact]
    public async Task DL009Extensions_TryAcquireInTransactionAsyncDbTransaction_ExplicitlyBindsCmdTransaction()
    {
        var connection = new FakeDbConnection();
        var transaction = new FakeDbTransaction(connection);
        DbTransaction? boundTransaction = null;

        connection.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            boundTransaction = cmd.Transaction;
            return Task.FromResult<object?>(true);
        };

        var result = await transaction.TryAcquireInTransactionAsync("orders:ext-bind-try", NullLogger.Instance);

        result.IsSuccess.Should().BeTrue();
        boundTransaction.Should().BeSameAs(transaction);
    }

    [Fact]
    public async Task DL009Extensions_AcquireInTransactionAsyncDbTransaction_ExplicitlyBindsCmdTransaction()
    {
        var connection = new FakeDbConnection();
        var transaction = new FakeDbTransaction(connection);
        DbTransaction? boundTransaction = null;

        connection.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            boundTransaction = cmd.Transaction;
            return Task.FromResult(1);
        };

        var result = await transaction.AcquireInTransactionAsync("orders:ext-bind-acquire", NullLogger.Instance);

        result.IsSuccess.Should().BeTrue();
        boundTransaction.Should().BeSameAs(transaction);
    }

    [Fact]
    public async Task DL009Extensions_SyncTransaction_ExplicitlyBindsSyncCmdTransaction()
    {
        var syncConn = new FakeSyncConnection();
        var syncTran = new FakeSyncTransaction(syncConn);
        IDbTransaction? tryBoundTran = null;
        IDbTransaction? acquireBoundTran = null;

        syncConn.ExecuteScalarHandler = cmd =>
        {
            tryBoundTran = cmd.Transaction;
            return true;
        };

        syncConn.ExecuteNonQueryHandler = cmd =>
        {
            acquireBoundTran = cmd.Transaction;
            return 1;
        };

        var tryResult = await syncTran.TryAcquireInTransactionAsync("orders:ext-sync-try", NullLogger.Instance);
        tryResult.IsSuccess.Should().BeTrue();
        tryBoundTran.Should().BeSameAs(syncTran);

        var acquireResult = await syncTran.AcquireInTransactionAsync("orders:ext-sync-acquire", NullLogger.Instance);
        acquireResult.IsSuccess.Should().BeTrue();
        acquireBoundTran.Should().BeSameAs(syncTran);
    }

    #endregion

    #region DL-016: PostgreSQL Deadlock Detection (40P01) Challenges

    private static bool InvokeIsDeadlockException(Exception ex)
    {
        var method = typeof(PostgresDistributedLockProvider).GetMethod(
            "IsDeadlockException",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static);
        return (bool)method!.Invoke(null, [ex])!;
    }

    [Theory]
    [InlineData("40P01", null, true)]
    [InlineData("40p01", null, true)]
    [InlineData(null, "40P01", true)]
    [InlineData(null, null, true, "ERROR: 40P01: deadlock detected")]
    [InlineData(null, null, true, "PostgreSQL: deadlock detected")]
    [InlineData(null, null, true, "DEADLOCK DETECTED (40P01) while waiting for advisory lock")]
    [InlineData("42P01", null, false)] // relation does not exist
    [InlineData("23505", null, false)] // unique_violation
    [InlineData("08006", null, false)] // connection failure
    [InlineData(null, null, false, "Connection terminated unexpectedly")]
    [InlineData(null, null, false, "syntax error at or near advisory")]
    public void DL016_IsDeadlockException_AdversarialOracle_ValidatesExpectedOutcomes(
        string? sqlState,
        string? dataSqlState,
        bool expectedIsDeadlock,
        string message = "Database operation error")
    {
        var ex = new CustomDbException(message, sqlState);
        if (dataSqlState is not null)
        {
            ex.Data["SqlState"] = dataSqlState;
        }

        bool result = InvokeIsDeadlockException(ex);
        result.Should().Be(expectedIsDeadlock);
    }

    [Fact]
    public void DL016IsDeadlockException_LowercaseDataSqlState_ExposesPatternMatchingCaseSensitivity()
    {
        // Finding: dbEx.Data["SqlState"] is "40P01" is case-sensitive, returning false for "40p01"
        // while dbEx.SqlState uses StringComparison.OrdinalIgnoreCase returning true for "40p01".
        var ex = new CustomDbException("error");
        ex.Data["SqlState"] = "40p01";

        bool result = InvokeIsDeadlockException(ex);
        result.Should().BeFalse("C# pattern matching is '40P01' is case-sensitive ordinal");
    }

    [Fact]
    public void DL016IsDeadlockException_GenericExceptionWithDeadlockMessage_ReturnsTrue()
    {
        var ex = new InvalidOperationException("deadlock detected (40P01)");
        InvokeIsDeadlockException(ex).Should().BeTrue();
    }

    [Fact]
    public void DL016IsDeadlockException_GenericExceptionWithoutDeadlock_ReturnsFalse()
    {
        var ex = new InvalidOperationException("Connection timeout expired");
        InvokeIsDeadlockException(ex).Should().BeFalse();
    }

    [Fact]
    public async Task DL016NonDeadlockExceptions_AreNotSwallowed_AndRethrow()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (_, _) => throw new CustomDbException("Syntax error", "42601");

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var act = () => provider.TryAcquireAsync("orders:syntax-error");
        await act.Should().ThrowAsync<CustomDbException>().WithMessage("Syntax error");
    }

    [Fact]
    public async Task DL016Session_AcquireAsyncWithTimeoutDeadlockVictim_Translated()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (_, _) => throw new CustomDbException("deadlock detected", "40P01");

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("orders:session-acquire-timeout-deadlock", TimeSpan.FromSeconds(2));

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task DL016Transaction_AcquireAsyncWithTimeoutDeadlockVictim_Translated()
    {
        var connection = new FakeDbConnection();
        var transaction = new FakeDbTransaction(connection);
        connection.ExecuteScalarAsyncHandler = (_, _) => throw new CustomDbException("deadlock detected", "40P01");

        var provider = new PostgresDistributedLockProvider(
            transaction,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("orders:tran-acquire-timeout-deadlock", TimeSpan.FromSeconds(2));

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task DL016CancellationPrecedence_AcquireAsync_PrioritizesCanceledOverDeadlock()
    {
        // Finding: In AcquireAsync, cancellation is explicitly checked in catch (Exception ex) before IsDeadlockException
        var connection = new FakeDbConnection();
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        connection.ExecuteNonQueryAsyncHandler = (_, _) => throw new CustomDbException("deadlock detected", "40P01");

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("orders:acquire-canceled-deadlock", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.Canceled);
    }

    [Fact]
    public async Task DL016CancellationPrecedence_TryAcquireAsync_DeadlockTakesPrecedenceWhenDbExceptionOccurs()
    {
        // Finding: In TryAcquireAsync, catch (Exception ex) checks IsDeadlockException first before cancellationToken
        var connection = new FakeDbConnection();
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        connection.ExecuteScalarAsyncHandler = (_, _) => throw new CustomDbException("deadlock detected", "40P01");

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("orders:try-canceled-deadlock", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    #endregion

    #region Connection Lifecycle & Pool Protection During Polling

    [Fact]
    public async Task Polling_SessionLockConnectionDisposedBeforeSleep_PreventsPoolStarvation()
    {
        var createdConnections = new List<FakeDbConnection>();
        int attemptCount = 0;

        var options = new PostgresLockOptions
        {
            InitialPollingInterval = TimeSpan.FromMilliseconds(5),
            MaxPollingInterval = TimeSpan.FromMilliseconds(10),
            JitterRatio = 0.0
        };

        var provider = new PostgresDistributedLockProvider(
            () =>
            {
                var conn = new FakeDbConnection();
                conn.ExecuteScalarAsyncHandler = (_, _) =>
                {
                    attemptCount++;
                    if (attemptCount < 5)
                    {
                        return Task.FromResult<object?>(false); // Lock held
                    }
                    return Task.FromResult<object?>(true); // Lock granted on 5th try
                };
                createdConnections.Add(conn);
                return conn;
            },
            NullLogger<PostgresDistributedLockProvider>.Instance,
            options);

        var result = await provider.TryAcquireAsync("orders:poll-disposal-check", TimeSpan.FromSeconds(2));

        result.IsSuccess.Should().BeTrue();
        createdConnections.Count.Should().Be(5);

        // Attempts 1 to 4 failed: verify their connections were immediately disposed
        for (int i = 0; i < 4; i++)
        {
            createdConnections[i].DisposeAsyncCallCount.Should().Be(1, $"Connection for attempt {i + 1} must be disposed before next retry");
        }

        // Attempt 5 succeeded: handle holds connection until disposal
        createdConnections[4].DisposeAsyncCallCount.Should().Be(0);
        await result.Value.DisposeAsync();
        createdConnections[4].DisposeAsyncCallCount.Should().Be(1);
    }

    #endregion
}
