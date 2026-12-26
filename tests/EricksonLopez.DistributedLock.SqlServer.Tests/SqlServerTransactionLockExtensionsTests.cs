// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.SqlServer;
using FluentAssertions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;

namespace EricksonLopez.DistributedLock.SqlServer.Tests;

public sealed class SqlServerTransactionLockExtensionsTests
{
    [Fact]
    public async Task TryAcquireInTransactionAsync_WithDbConnection_ReturnsSuccessWhenCodeZeroOrPositive()
    {
        var conn = new FakeDbConnection();
        FakeDbCommand? capturedCmd = null;

        conn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            capturedCmd = cmd;
            return Task.FromResult<object?>(0);
        };

        var tx = new FakeDbTransaction(conn);
        var result = await tx.TryAcquireInTransactionAsync("tenant-orders", NullLogger.Instance);

        result.IsSuccess.Should().BeTrue();
        result.Value.ResourceId.Should().Be("tenant-orders");
        result.Value.LockId.Should().NotBe(0);
        result.Value.HandleLostToken.Should().Be(CancellationToken.None);
        await result.Value.DisposeAsync();

        capturedCmd.Should().NotBeNull();
        capturedCmd!.CommandText.Should().Contain("sys.sp_getapplock");
        capturedCmd.Parameters["@Resource"].Value.Should().Be("tenant-orders");
        capturedCmd.Transaction.Should().Be(tx);
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_WithDbConnection_ReturnsLockAlreadyHeldWhenCodeNegative()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-1);

        var tx = new FakeDbTransaction(conn);
        var result = await tx.TryAcquireInTransactionAsync("tenant-orders", NullLogger.Instance);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_WithLongResourceId_NormalizesResourceKey()
    {
        var longKey = new string('x', 300);
        var expectedHash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(longKey)));

        var conn = new FakeDbConnection();
        FakeDbCommand? capturedCmd = null;

        conn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            capturedCmd = cmd;
            return Task.FromResult<object?>(0);
        };

        var tx = new FakeDbTransaction(conn);
        var result = await tx.TryAcquireInTransactionAsync(longKey, NullLogger.Instance);

        result.IsSuccess.Should().BeTrue();
        capturedCmd.Should().NotBeNull();
        capturedCmd!.Parameters["@Resource"].Value.Should().Be(expectedHash);
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_WithNonDbConnection_ReturnsSuccessWhenCodeZeroOrPositive()
    {
        var syncConn = new FakeSyncConnection();
        FakeSyncCommand? capturedCmd = null;

        syncConn.ExecuteScalarHandler = cmd =>
        {
            capturedCmd = cmd;
            return 0;
        };

        var syncTx = new FakeSyncTransaction(syncConn);
        var result = await ((IDbTransaction)syncTx).TryAcquireInTransactionAsync("sync-resource", NullLogger.Instance);

        result.IsSuccess.Should().BeTrue();
        result.Value.ResourceId.Should().Be("sync-resource");

        capturedCmd.Should().NotBeNull();
        capturedCmd!.CommandText.Should().Contain("sys.sp_getapplock");
        ((IDbDataParameter)capturedCmd.Parameters["@Resource"]).Value.Should().Be("sync-resource");
        capturedCmd.Transaction.Should().Be(syncTx);
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_WithNonDbConnection_ReturnsLockAlreadyHeldWhenCodeNegative()
    {
        var syncConn = new FakeSyncConnection();
        syncConn.ExecuteScalarHandler = _ => -1;

        var syncTx = new FakeSyncTransaction(syncConn);
        var result = await ((IDbTransaction)syncTx).TryAcquireInTransactionAsync("sync-resource", NullLogger.Instance);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
    }

    [Fact]
    public async Task AcquireInTransactionAsync_WithDbConnection_ReturnsSuccessWhenCodeZeroOrPositive()
    {
        var conn = new FakeDbConnection();
        FakeDbCommand? capturedCmd = null;

        conn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            capturedCmd = cmd;
            return Task.FromResult<object?>(0);
        };

        var tx = new FakeDbTransaction(conn);
        var result = await tx.AcquireInTransactionAsync("order-checkout", NullLogger.Instance);

        result.IsSuccess.Should().BeTrue();
        result.Value.ResourceId.Should().Be("order-checkout");
        capturedCmd.Should().NotBeNull();
        capturedCmd!.CommandText.Should().Contain("sys.sp_getapplock");
        capturedCmd.Parameters["@Resource"].Value.Should().Be("order-checkout");
    }

    [Fact]
    public async Task AcquireInTransactionAsync_WithDbConnection_ThrowsInvalidOperationExceptionWhenCodeMinus999()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-999);

        var tx = new FakeDbTransaction(conn);
        var act = () => tx.AcquireInTransactionAsync("order-checkout", NullLogger.Instance);

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task AcquireInTransactionAsync_WithNonDbConnection_ReturnsSuccessWhenCodeZeroOrPositive()
    {
        var syncConn = new FakeSyncConnection();
        FakeSyncCommand? capturedCmd = null;

        syncConn.ExecuteScalarHandler = cmd =>
        {
            capturedCmd = cmd;
            return 0;
        };

        var syncTx = new FakeSyncTransaction(syncConn);
        var result = await ((IDbTransaction)syncTx).AcquireInTransactionAsync("sync-key", NullLogger.Instance);

        result.IsSuccess.Should().BeTrue();
        capturedCmd.Should().NotBeNull();
        capturedCmd!.CommandText.Should().Contain("sys.sp_getapplock");
        ((IDbDataParameter)capturedCmd.Parameters["@Resource"]).ParameterName.Should().Be("@Resource");
        ((IDbDataParameter)capturedCmd.Parameters["@Resource"]).Value.Should().Be("sync-key");
    }

    [Fact]
    public async Task AcquireInTransactionAsync_WithNonDbConnection_ReturnsLockAlreadyHeldWhenCodeNegative()
    {
        var syncConn = new FakeSyncConnection();
        syncConn.ExecuteScalarHandler = _ => -1;

        var syncTx = new FakeSyncTransaction(syncConn);
        var result = await ((IDbTransaction)syncTx).AcquireInTransactionAsync("sync-key", NullLogger.Instance);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_DbTransactionOverload_ForwardsToImplementation()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);

        DbTransaction tx = new FakeDbTransaction(conn);
        var result = await tx.TryAcquireInTransactionAsync("res-db-tx", NullLogger.Instance);

        result.IsSuccess.Should().BeTrue();
    }

    [Fact]
    public async Task AcquireInTransactionAsync_DbTransactionOverload_ForwardsToImplementation()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(0);

        DbTransaction tx = new FakeDbTransaction(conn);
        var result = await tx.AcquireInTransactionAsync("res-db-tx", NullLogger.Instance);

        result.IsSuccess.Should().BeTrue();
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_NullTransaction_ThrowsArgumentNullException()
    {
        IDbTransaction transaction = null!;
        var act = () => transaction.TryAcquireInTransactionAsync("res-1", NullLogger.Instance);
        await act.Should().ThrowAsync<ArgumentNullException>().WithParameterName("transaction");
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData(null)]
    public async Task TryAcquireInTransactionAsync_InvalidResourceId_ThrowsArgumentException(string? resId)
    {
        var transaction = Substitute.For<IDbTransaction>();
        var act = () => transaction.TryAcquireInTransactionAsync(resId!, NullLogger.Instance);
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_NullLogger_ThrowsArgumentNullException()
    {
        var conn = new FakeDbConnection();
        var transaction = new FakeDbTransaction(conn);
        var act = () => transaction.TryAcquireInTransactionAsync("res-1", null!);
        await act.Should().ThrowAsync<ArgumentNullException>().WithParameterName("logger");
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_WithExactly255Characters_PreservesKeyIntact()
    {
        var exactKey = new string('k', 255);
        var conn = new FakeDbConnection();
        FakeDbCommand? capturedCmd = null;

        conn.ExecuteScalarAsyncHandler = (cmd, _) =>
        {
            capturedCmd = cmd;
            return Task.FromResult<object?>(0);
        };

        var tx = new FakeDbTransaction(conn);
        var result = await tx.TryAcquireInTransactionAsync(exactKey, NullLogger.Instance);

        result.IsSuccess.Should().BeTrue();
        capturedCmd.Should().NotBeNull();
        capturedCmd!.Parameters["@Resource"].Value.Should().Be(exactKey);
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_NullConnection_ThrowsInvalidOperationException()
    {
        var transaction = Substitute.For<IDbTransaction>();
        transaction.Connection.Returns((IDbConnection)null!);

        var act = () => transaction.TryAcquireInTransactionAsync("res-1", NullLogger.Instance);
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*Transaction connection cannot be null.*");
    }

    [Fact]
    public async Task AcquireInTransactionAsync_NullTransaction_ThrowsArgumentNullException()
    {
        IDbTransaction transaction = null!;
        var act = () => transaction.AcquireInTransactionAsync("res-1", NullLogger.Instance);
        await act.Should().ThrowAsync<ArgumentNullException>().WithParameterName("transaction");
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData(null)]
    public async Task AcquireInTransactionAsync_InvalidResourceId_ThrowsArgumentException(string? resId)
    {
        var transaction = Substitute.For<IDbTransaction>();
        var act = () => transaction.AcquireInTransactionAsync(resId!, NullLogger.Instance);
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task AcquireInTransactionAsync_NullLogger_ThrowsArgumentNullException()
    {
        var conn = new FakeDbConnection();
        var transaction = new FakeDbTransaction(conn);
        var act = () => transaction.AcquireInTransactionAsync("res-1", null!);
        await act.Should().ThrowAsync<ArgumentNullException>().WithParameterName("logger");
    }

    [Fact]
    public async Task AcquireInTransactionAsync_NullConnection_ThrowsInvalidOperationException()
    {
        var transaction = Substitute.For<IDbTransaction>();
        transaction.Connection.Returns((IDbConnection)null!);

        var act = () => transaction.AcquireInTransactionAsync("res-1", NullLogger.Instance);
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*Transaction connection cannot be null.*");
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_WithDeadlockMinus3_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-3);

        var tx = new FakeDbTransaction(conn);
        var result = await tx.TryAcquireInTransactionAsync("tenant-deadlock", NullLogger.Instance);

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_WithSqlException1205_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205);

        var tx = new FakeDbTransaction(conn);
        var result = await tx.TryAcquireInTransactionAsync("tenant-deadlock-ex", NullLogger.Instance);

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task AcquireInTransactionAsync_WithDeadlockMinus3_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(-3);

        var tx = new FakeDbTransaction(conn);
        var result = await tx.AcquireInTransactionAsync("tenant-deadlock-acq", NullLogger.Instance);

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task AcquireInTransactionAsync_WithSqlException1205_ReturnsDeadlockVictim()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteScalarAsyncHandler = (_, _) => throw CreateSqlException(1205);

        var tx = new FakeDbTransaction(conn);
        var result = await tx.AcquireInTransactionAsync("tenant-deadlock-acq-ex", NullLogger.Instance);

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    private static SqlException CreateSqlException(int errorNumber, string message = "Deadlock victim error 1205")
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
}
