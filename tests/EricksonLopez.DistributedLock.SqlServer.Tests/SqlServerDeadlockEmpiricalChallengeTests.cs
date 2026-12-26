// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.SqlServer;
using EricksonLopez.Result;
using FluentAssertions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace EricksonLopez.DistributedLock.SqlServer.Tests;

[Trait("Category", "EmpiricalChallenge")]
public sealed class SqlServerDeadlockEmpiricalChallengeTests
{
    private readonly NullLogger<SqlServerDistributedLockProvider> _logger = NullLogger<SqlServerDistributedLockProvider>.Instance;
    private readonly NullLogger _nullLogger = NullLogger.Instance;

    #region Helper to fabricate SqlException with arbitrary error numbers

    private static SqlException CreateSqlException(int errorNumber, string message = "Simulated SQL exception")
    {
        var errorCollectionType = typeof(SqlErrorCollection);
        var errorCollection = (SqlErrorCollection)RuntimeHelpers.GetUninitializedObject(errorCollectionType);

        var errorType = typeof(SqlError);
        var ctors = errorType.GetConstructors(BindingFlags.NonPublic | BindingFlags.Instance);
        var ctor = ctors[0];
        var parameters = ctor.GetParameters();
        var args = new object?[parameters.Length];
        for (int i = 0; i < parameters.Length; i++)
        {
            if (parameters[i].Name?.Equals("infoNumber", StringComparison.OrdinalIgnoreCase) == true)
                args[i] = errorNumber;
            else if (parameters[i].ParameterType == typeof(string))
                args[i] = message;
            else if (parameters[i].ParameterType == typeof(int))
                args[i] = errorNumber;
            else if (parameters[i].ParameterType == typeof(byte))
                args[i] = (byte)1;
            else if (parameters[i].ParameterType == typeof(uint))
                args[i] = 0u;
            else
                args[i] = null;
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

        if (createMethod is not null)
        {
            return (SqlException)createMethod.Invoke(null, new object?[] { errorCollection, "16.0.1000" })!;
        }

        throw new InvalidOperationException("Could not create SqlException via reflection.");
    }

    #endregion

    #region 1. Error 1205 Deadlock Victim Handling Across All Scopes

    [Fact]
    public async Task SessionScopeTryAcquireHandleAsync_WithError1205_ReturnsDeadlockVictimAndDisposesConnection()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205, "Transaction was deadlocked");

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-deadlock-try-session");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionScopeTryAcquireHandleAsync_WithTimeoutWithError1205_ReturnsDeadlockVictimAndDisposesConnection()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205, "Transaction was deadlocked");

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-deadlock-try-timeout-session", TimeSpan.FromSeconds(5));

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionScopeAcquireHandleAsync_WithError1205_ReturnsDeadlockVictimAndDisposesConnection()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205, "Transaction was deadlocked");

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);
        var result = await provider.AcquireHandleAsync("res-deadlock-acq-session");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionScopeTryAcquireAsync_WithError1205_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205, "Transaction was deadlocked");

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireAsync("res-deadlock-disp-try");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionScopeTryAcquireAsync_WithTimeoutWithError1205_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205, "Transaction was deadlocked");

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireAsync("res-deadlock-disp-try-to", TimeSpan.FromSeconds(5));

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionScopeAcquireAsync_WithError1205_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205, "Transaction was deadlocked");

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);
        var result = await provider.AcquireAsync("res-deadlock-disp-acq");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task TransactionScopeTryAcquireHandleAsync_WithError1205_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205, "Transaction was deadlocked");

        var provider = new SqlServerDistributedLockProvider(conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-deadlock-tx-try");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task TransactionScopeTryAcquireHandleAsync_WithTimeoutWithError1205_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205, "Transaction was deadlocked");

        var provider = new SqlServerDistributedLockProvider(conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-deadlock-tx-try-to", TimeSpan.FromSeconds(5));

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task TransactionScopeAcquireHandleAsync_WithError1205_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205, "Transaction was deadlocked");

        var provider = new SqlServerDistributedLockProvider(conn, _logger);
        var result = await provider.AcquireHandleAsync("res-deadlock-tx-acq");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task TransactionExtensions_DbTransactionTryAcquireInTransactionAsyncWithError1205_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205);
        var tx = new FakeDbTransaction(conn);

        var result = await tx.TryAcquireInTransactionAsync("res-ext-tx-try", _nullLogger);

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task TransactionExtensions_DbTransactionAcquireInTransactionAsyncWithError1205_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205);
        var tx = new FakeDbTransaction(conn);

        var result = await tx.AcquireInTransactionAsync("res-ext-tx-acq", _nullLogger);

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    #endregion

    #region 2. Return Code -3 Deadlock Victim Handling Across All Scopes

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SessionScope_ReturnCodeMinus3_ReturnsDeadlockVictim(bool withTimeout)
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-3);

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);
        var result = withTimeout
            ? await provider.TryAcquireHandleAsync("res-rc3-to", TimeSpan.FromSeconds(2))
            : await provider.TryAcquireHandleAsync("res-rc3-noto");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionScopeBlockingAcquire_ReturnCodeMinus3_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-3);

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);
        var result = await provider.AcquireHandleAsync("res-rc3-acq");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task TransactionScope_ReturnCodeMinus3_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-3);

        var provider = new SqlServerDistributedLockProvider(conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-rc3-tx");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task TransactionExtensions_ReturnCodeMinus3_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-3);
        var tx = new FakeDbTransaction(conn);

        var resTry = await tx.TryAcquireInTransactionAsync("res-ext-rc3-try", _nullLogger);
        resTry.IsFailure.Should().BeTrue();
        resTry.Error.Should().Be(DistributedLockErrors.DeadlockVictim);

        var resAcq = await tx.AcquireInTransactionAsync("res-ext-rc3-acq", _nullLogger);
        resAcq.IsFailure.Should().BeTrue();
        resAcq.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    #endregion

    #region 3. Non-Deadlock SqlExceptions MUST NOT Be Swallowed Or Mapped to DeadlockVictim

    [Theory]
    [InlineData(2, "Connection failure")] // Network / Connection failure
    [InlineData(-2, "Execution timeout expired")] // Client-side command timeout
    [InlineData(208, "Invalid object name 'sys.sp_getapplock'")] // Syntax / schema error
    [InlineData(229, "The EXECUTE permission was denied on sys.sp_getapplock")] // Permission denied
    [InlineData(2627, "Violation of PRIMARY KEY constraint")] // Key constraint error
    [InlineData(18456, "Login failed for user")] // Authentication error
    [InlineData(50000, "User custom error")] // Custom error
    public async Task SessionScopeTryAcquireHandleAsync_NonDeadlockSqlException_IsRethrownAndDisposesConnection(
        int errorNumber,
        string message)
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(errorNumber, message);

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);

        var act = () => provider.TryAcquireHandleAsync("res-nondeadlock-try");

        var thrown = await act.Should().ThrowAsync<SqlException>();
        thrown.Which.Number.Should().Be(errorNumber);
        thrown.Which.Message.Should().Contain(message);

        // Crucial invariant: connection must still be cleaned up on unexpected error
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Theory]
    [InlineData(2, "Connection failure")]
    [InlineData(-2, "Execution timeout expired")]
    [InlineData(208, "Invalid object name")]
    [InlineData(229, "Permission denied")]
    public async Task SessionScopeTryAcquireHandleAsync_WithTimeoutNonDeadlockSqlException_IsRethrown(
        int errorNumber,
        string message)
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(errorNumber, message);

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);

        var act = () => provider.TryAcquireHandleAsync("res-nondeadlock-to", TimeSpan.FromSeconds(3));

        var thrown = await act.Should().ThrowAsync<SqlException>();
        thrown.Which.Number.Should().Be(errorNumber);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Theory]
    [InlineData(2, "Connection failure")]
    [InlineData(-2, "Execution timeout expired")]
    [InlineData(229, "Permission denied")]
    public async Task SessionScopeAcquireHandleAsync_NonDeadlockSqlException_IsRethrown(
        int errorNumber,
        string message)
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(errorNumber, message);

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);

        var act = () => provider.AcquireHandleAsync("res-nondeadlock-acq");

        var thrown = await act.Should().ThrowAsync<SqlException>();
        thrown.Which.Number.Should().Be(errorNumber);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Theory]
    [InlineData(2, "Connection failure")]
    [InlineData(208, "Invalid object name")]
    [InlineData(229, "Permission denied")]
    public async Task SessionScopeTryAcquireAsync_NonDeadlockSqlException_IsRethrown(
        int errorNumber,
        string message)
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(errorNumber, message);

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);

        var act = () => provider.TryAcquireAsync("res-disp-nondeadlock");

        var thrown = await act.Should().ThrowAsync<SqlException>();
        thrown.Which.Number.Should().Be(errorNumber);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Theory]
    [InlineData(2, "Connection failure")]
    [InlineData(229, "Permission denied")]
    public async Task SessionScopeAcquireAsync_NonDeadlockSqlException_IsRethrown(
        int errorNumber,
        string message)
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(errorNumber, message);

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);

        var act = () => provider.AcquireAsync("res-disp-acq-nondeadlock");

        var thrown = await act.Should().ThrowAsync<SqlException>();
        thrown.Which.Number.Should().Be(errorNumber);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Theory]
    [InlineData(208, "Invalid object name")]
    [InlineData(229, "Permission denied")]
    public async Task TransactionScopeTryAcquireHandleAsync_NonDeadlockSqlException_IsRethrown(
        int errorNumber,
        string message)
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(errorNumber, message);

        var provider = new SqlServerDistributedLockProvider(conn, _logger);

        var act = () => provider.TryAcquireHandleAsync("res-tx-nondeadlock");

        var thrown = await act.Should().ThrowAsync<SqlException>();
        thrown.Which.Number.Should().Be(errorNumber);
    }

    [Theory]
    [InlineData(208, "Invalid object name")]
    [InlineData(229, "Permission denied")]
    public async Task TransactionScopeAcquireHandleAsync_NonDeadlockSqlException_IsRethrown(
        int errorNumber,
        string message)
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(errorNumber, message);

        var provider = new SqlServerDistributedLockProvider(conn, _logger);

        var act = () => provider.AcquireHandleAsync("res-tx-acq-nondeadlock");

        var thrown = await act.Should().ThrowAsync<SqlException>();
        thrown.Which.Number.Should().Be(errorNumber);
    }

    [Theory]
    [InlineData(208, "Invalid object name")]
    [InlineData(229, "Permission denied")]
    public async Task TransactionExtensions_NonDeadlockSqlException_IsRethrown(
        int errorNumber,
        string message)
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(errorNumber, message);
        var tx = new FakeDbTransaction(conn);

        var actTry = () => tx.TryAcquireInTransactionAsync("res-ext-tx-try-nondeadlock", _nullLogger);
        var thrownTry = await actTry.Should().ThrowAsync<SqlException>();
        thrownTry.Which.Number.Should().Be(errorNumber);

        var actAcq = () => tx.AcquireInTransactionAsync("res-ext-tx-acq-nondeadlock", _nullLogger);
        var thrownAcq = await actAcq.Should().ThrowAsync<SqlException>();
        thrownAcq.Which.Number.Should().Be(errorNumber);
    }

    #endregion

    #region 4. Non-Deadlock Return Codes NEVER Map to DeadlockVictim

    [Theory]
    [InlineData(0, true)] // Success
    [InlineData(1, true)] // Success (granted after waiting)
    [InlineData(-1, false)] // Lock already held
    [InlineData(-2, false)] // Canceled
    public async Task SessionScope_NonDeadlockReturnCodes_DoNotReturnDeadlockVictim(int returnCode, bool isSuccess)
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(returnCode);

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-rc-check");

        if (isSuccess)
        {
            result.IsSuccess.Should().BeTrue();
            await result.Value.DisposeAsync();
        }
        else
        {
            result.IsFailure.Should().BeTrue();
            result.Error.Should().NotBe(DistributedLockErrors.DeadlockVictim,
                $"Return code {returnCode} is not -3 and must not be mapped to DeadlockVictim.");
            result.Error.Should().Be(returnCode == -2 ? DistributedLockErrors.Canceled : DistributedLockErrors.LockAlreadyHeld);
        }
    }

    [Fact]
    public async Task SessionScope_ReturnCodeMinus999_ThrowsInvalidOperationException()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-999);

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);
        var act = () => provider.TryAcquireHandleAsync("res-rc-999");

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task SessionScopeWithTimeout_ReturnCodeMinus1_ReturnsTimeoutNotDeadlock()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-1);

        var provider = new SqlServerDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-to-rc1", TimeSpan.FromSeconds(3));

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.Timeout);
        result.Error.Should().NotBe(DistributedLockErrors.DeadlockVictim);
    }

    #endregion
}
