// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.PostgreSql;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.DistributedLock.PostgreSql.Tests;

public sealed class PostgresDistributedLockProviderTests
{
    #region Constructor & Guard Tests

    [Fact]
    public void Constructor_NullTransaction_ThrowsArgumentNullException()
    {
        var act = () => new PostgresDistributedLockProvider((IDbTransaction)null!, NullLogger<PostgresDistributedLockProvider>.Instance);
        act.Should().Throw<ArgumentNullException>().WithParameterName("transaction");
    }

    [Fact]
    public void Constructor_TransactionWithNullConnection_ThrowsArgumentException()
    {
        var tran = Substitute.For<IDbTransaction>();
        tran.Connection.Returns((IDbConnection)null!);
        var act = () => new PostgresDistributedLockProvider(tran, NullLogger<PostgresDistributedLockProvider>.Instance);
        act.Should().Throw<ArgumentException>().WithParameterName("transaction");
    }

    [Fact]
    public void Constructor_NullConnectionFactory_ThrowsArgumentNullException()
    {
        var act = () => new PostgresDistributedLockProvider((Func<DbConnection>)null!, NullLogger<PostgresDistributedLockProvider>.Instance);
        act.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");
    }

    [Fact]
    public void Constructor_NullLogger_ThrowsArgumentNullException()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        var act1 = () => new PostgresDistributedLockProvider(tran, null!);
        act1.Should().Throw<ArgumentNullException>().WithParameterName("logger");

        var act2 = () => new PostgresDistributedLockProvider(() => connection, null!);
        act2.Should().Throw<ArgumentNullException>().WithParameterName("logger");
    }

    [Fact]
    public void Constructor_WithOptions_InitializesCorrectly()
    {
        var options = new PostgresLockOptions { CommandTimeoutSeconds = 42 };
        var provider = new PostgresDistributedLockProvider(
            () => new FakeDbConnection(),
            NullLogger<PostgresDistributedLockProvider>.Instance,
            options);

        provider.Should().NotBeNull();
    }

    [Fact]
    public void Constructor_WithIOptions_InitializesCorrectly()
    {
        var options = Options.Create(new PostgresLockOptions { CommandTimeoutSeconds = 50 });
        var provider = new PostgresDistributedLockProvider(
            () => new FakeDbConnection(),
            NullLogger<PostgresDistributedLockProvider>.Instance,
            options);

        provider.Should().NotBeNull();
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData(null)]
    public async Task TryAcquireAsync_InvalidResourceId_ThrowsArgumentException(string? resourceId)
    {
        var connection = new FakeDbConnection();
        var provider = new PostgresDistributedLockProvider(() => connection, NullLogger<PostgresDistributedLockProvider>.Instance);

        var act = () => provider.TryAcquireAsync(resourceId!);
        await act.Should().ThrowAsync<ArgumentException>();

        var actTimeout = () => provider.TryAcquireAsync(resourceId!, TimeSpan.FromSeconds(5));
        await actTimeout.Should().ThrowAsync<ArgumentException>();
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData(null)]
    public async Task AcquireAsync_InvalidResourceId_ThrowsArgumentException(string? resourceId)
    {
        var connection = new FakeDbConnection();
        var provider = new PostgresDistributedLockProvider(() => connection, NullLogger<PostgresDistributedLockProvider>.Instance);

        var act = () => provider.AcquireAsync(resourceId!);
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData(null)]
    public void GenerateLockId_InvalidResourceId_ThrowsArgumentException(string? resourceId)
    {
        var act = () => PostgresDistributedLockProvider.GenerateLockId(resourceId!);
        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void GenerateLockId_DefaultScenario_GeneratesDeterministic64BitHashes()
    {
        const string resource = "invoices:2026:january";
        var id1 = PostgresDistributedLockProvider.GenerateLockId(resource);
        var id2 = PostgresDistributedLockProvider.GenerateLockId(resource);

        id1.Should().Be(id2);
        id1.Should().NotBe(0);

        var differentId = PostgresDistributedLockProvider.GenerateLockId("invoices:2026:february");
        differentId.Should().NotBe(id1);
    }

    #endregion

    #region Session-Level Locking Tests

    [Fact]
    public async Task SessionTryAcquireAsync_WhenClosedConnection_OpensConnectionAndReturnsHandle()
    {
        var connection = new FakeDbConnection();
        connection.SetState(ConnectionState.Closed);
        var executedSql = string.Empty;

        connection.ExecuteScalarAsyncHandler = (cmd, ct) =>
        {
            executedSql = cmd.CommandText;
            return Task.FromResult<object?>(true);
        };

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance,
            new PostgresLockOptions { CommandTimeoutSeconds = 30 });

        var result = await provider.TryAcquireAsync("orders:session-1");

        result.IsSuccess.Should().BeTrue();
        result.Value.Should().BeOfType<PostgresAdvisoryLockHandle>();
        connection.OpenAsyncCallCount.Should().Be(1);
        executedSql.Should().Be("SELECT pg_try_advisory_lock(@LockId);");
        connection.CommandsCreated.Should().ContainSingle(c => c.CommandTimeout == 30);

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WhenAlreadyHeld_ReturnsLockAlreadyHeldAndDisposesConnection()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(false);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("orders:held");

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
        connection.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WhenCanceled_ReturnsCanceledResultAndDisposesConnection()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => throw new OperationCanceledException(ct);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("orders:cancel", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
        connection.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WhenQueryThrows_LogsErrorDisposesConnectionAndRethrows()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => throw new InvalidOperationException("PG connection severed");

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var act = () => provider.TryAcquireAsync("orders:error");
        await act.Should().ThrowAsync<InvalidOperationException>();

        connection.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WithZeroOrNegativeTimeout_DelegatesToImmediateTryAcquire()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(true);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("orders:zero-timeout", TimeSpan.Zero);

        result.IsSuccess.Should().BeTrue();
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WithTimeoutWhenAcquiredAfterPolling_ReturnsSuccess()
    {
        var connection = new FakeDbConnection();
        var attempts = 0;
        connection.ExecuteScalarAsyncHandler = (cmd, ct) =>
        {
            attempts++;
            return Task.FromResult<object?>(attempts >= 2);
        };

        var options = new PostgresLockOptions
        {
            InitialPollingInterval = TimeSpan.FromMilliseconds(5),
            MaxPollingInterval = TimeSpan.FromMilliseconds(10),
            JitterRatio = 0.1
        };

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance,
            options);

        var result = await provider.TryAcquireAsync("orders:polling-success", TimeSpan.FromSeconds(2));

        result.IsSuccess.Should().BeTrue();
        attempts.Should().BeGreaterThanOrEqualTo(2);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WithTimeoutWhenTimeoutExpires_ReturnsTimeout()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(false);

        var options = new PostgresLockOptions
        {
            InitialPollingInterval = TimeSpan.FromMilliseconds(5),
            MaxPollingInterval = TimeSpan.FromMilliseconds(10),
            JitterRatio = 0.0
        };

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance,
            options);

        var result = await provider.TryAcquireAsync("orders:polling-timeout", TimeSpan.FromMilliseconds(30));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
        connection.DisposeAsyncCallCount.Should().BeGreaterThanOrEqualTo(1);
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WithTimeoutWhenTokenCanceledBeforeLoop_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var connection = new FakeDbConnection();
        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("orders:polling-cancel-early", TimeSpan.FromSeconds(1), cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
        connection.DisposeAsyncCallCount.Should().Be(0);
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WithTimeoutWhenCanceledDuringPollingDelay_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        var connection = new FakeDbConnection();
        var attempts = 0;

        connection.ExecuteScalarAsyncHandler = (cmd, ct) =>
        {
            attempts++;
            cts.Cancel();
            return Task.FromResult<object?>(false);
        };

        var options = new PostgresLockOptions
        {
            InitialPollingInterval = TimeSpan.FromMilliseconds(200)
        };

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance,
            options);

        var result = await provider.TryAcquireAsync("orders:polling-cancel-delay", TimeSpan.FromSeconds(2), cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
        connection.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WithTimeoutWhenQueryThrows_LogsErrorAndRethrows()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => throw new InvalidOperationException("Fatal database error");

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var act = () => provider.TryAcquireAsync("orders:polling-throw", TimeSpan.FromSeconds(2));
        await act.Should().ThrowAsync<InvalidOperationException>();

        connection.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionAcquireAsync_WhenClosedConnection_OpensConnectionAndReturnsHandle()
    {
        var connection = new FakeDbConnection();
        connection.SetState(ConnectionState.Closed);
        var executedSql = string.Empty;

        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) =>
        {
            executedSql = cmd.CommandText;
            return Task.FromResult(1);
        };

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("orders:blocking-session");

        result.IsSuccess.Should().BeTrue();
        result.Value.Should().BeOfType<PostgresAdvisoryLockHandle>();
        connection.OpenAsyncCallCount.Should().Be(1);
        executedSql.Should().Be("SELECT pg_advisory_lock(@LockId);");

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task SessionAcquireAsync_WhenOperationCanceled_ReturnsCanceledResult()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var connection = new FakeDbConnection();
        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) => throw new OperationCanceledException(ct);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("orders:blocking-cancel", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
        connection.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionAcquireAsync_WhenExceptionWithCancellationRequested_ReturnsCanceledResult()
    {
        using var cts = new CancellationTokenSource();
        var connection = new FakeDbConnection();

        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) =>
        {
            cts.Cancel();
            throw new InvalidOperationException("Connection broken during lock wait");
        };

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("orders:blocking-ex-cancel", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
        connection.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionAcquireAsync_WhenUnexpectedExceptionOccurs_DisposesConnectionAndRethrows()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) => throw new InvalidOperationException("Fatal unexpected error");

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var act = () => provider.AcquireAsync("orders:blocking-error");
        await act.Should().ThrowAsync<InvalidOperationException>();

        connection.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task SessionAcquireAsync_WithInfiniteTimeout_DelegatesToUnboundedAcquireAsync()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) => Task.FromResult(1);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("orders:infinite", Timeout.InfiniteTimeSpan);

        result.IsSuccess.Should().BeTrue();
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task SessionAcquireAsync_WithBoundedTimeout_DelegatesToTryAcquireAsyncWithTimeout()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(true);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("orders:bounded-timeout", TimeSpan.FromSeconds(2));

        result.IsSuccess.Should().BeTrue();
        await result.Value.DisposeAsync();
    }

    #endregion

    #region Transaction-Bound Locking Tests

    [Fact]
    public async Task TransactionTryAcquireAsync_WhenAcquired_ReturnsSuccessNoOpHandle()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        var executedSql = string.Empty;

        connection.ExecuteScalarAsyncHandler = (cmd, ct) =>
        {
            cmd.Transaction.Should().Be(tran);
            executedSql = cmd.CommandText;
            return Task.FromResult<object?>(true);
        };

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("invoice:xact-success");

        result.IsSuccess.Should().BeTrue();
        result.Value.Should().BeOfType<NoOpAsyncDisposable>();
        executedSql.Should().Be("SELECT pg_try_advisory_xact_lock(@LockId);");
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WhenAlreadyHeld_ReturnsLockAlreadyHeld()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(false);

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("invoice:xact-held");

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WhenCanceled_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => throw new OperationCanceledException(ct);

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("invoice:xact-cancel", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WhenQueryThrows_LogsErrorAndRethrows()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => throw new InvalidOperationException("Transaction aborted");

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var act = () => provider.TryAcquireAsync("invoice:xact-error");
        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WithTimeoutWhenAcquired_ReturnsSuccess()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(true);

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("invoice:xact-timeout-success", TimeSpan.FromSeconds(2));

        result.IsSuccess.Should().BeTrue();
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WithTimeoutWhenTimeoutExpires_ReturnsTimeout()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(false);

        var options = new PostgresLockOptions
        {
            InitialPollingInterval = TimeSpan.FromMilliseconds(5),
            MaxPollingInterval = TimeSpan.FromMilliseconds(10),
            JitterRatio = 0.0
        };

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance,
            options);

        var result = await provider.TryAcquireAsync("invoice:xact-timeout-fail", TimeSpan.FromMilliseconds(30));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WithTimeoutWhenTokenCanceledEarly_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("invoice:xact-cancel-early", TimeSpan.FromSeconds(1), cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WithTimeoutWhenCanceledDuringPollingDelay_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);

        connection.ExecuteScalarAsyncHandler = (cmd, ct) =>
        {
            cts.Cancel();
            return Task.FromResult<object?>(false);
        };

        var options = new PostgresLockOptions
        {
            InitialPollingInterval = TimeSpan.FromMilliseconds(200)
        };

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance,
            options);

        var result = await provider.TryAcquireAsync("invoice:xact-cancel-delay", TimeSpan.FromSeconds(2), cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WithTimeoutWhenQueryThrows_LogsErrorAndRethrows()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => throw new InvalidOperationException("Fatal error");

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var act = () => provider.TryAcquireAsync("invoice:xact-throw", TimeSpan.FromSeconds(1));
        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task TransactionAcquireAsync_WhenAcquired_ReturnsSuccessNoOpHandle()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        var executedSql = string.Empty;

        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) =>
        {
            cmd.Transaction.Should().Be(tran);
            executedSql = cmd.CommandText;
            return Task.FromResult(1);
        };

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("invoice:blocking-xact");

        result.IsSuccess.Should().BeTrue();
        result.Value.Should().BeOfType<NoOpAsyncDisposable>();
        executedSql.Should().Be("SELECT pg_advisory_xact_lock(@LockId);");
    }

    [Fact]
    public async Task TransactionAcquireAsync_WhenOperationCanceled_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) => throw new OperationCanceledException(ct);

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("invoice:blocking-xact-cancel", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task TransactionAcquireAsync_WhenExceptionWithCancellationRequested_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);

        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) =>
        {
            cts.Cancel();
            throw new InvalidOperationException("Error during acquire");
        };

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("invoice:blocking-xact-cancel-ex", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task TransactionAcquireAsync_WhenUnexpectedExceptionOccurs_LogsErrorAndRethrows()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) => throw new InvalidOperationException("Catastrophic failure");

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var act = () => provider.AcquireAsync("invoice:blocking-xact-error");
        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    #endregion

    #region Pure IDbConnection (Sync Fallback) Tests

    [Fact]
    public async Task SyncConnection_TryAcquireAsync_ExecutesSyncScalarAndReturnsSuccess()
    {
        var syncConn = new FakeSyncConnection();
        var syncTran = new FakeSyncTransaction(syncConn);
        var executedSql = string.Empty;

        syncConn.ExecuteScalarHandler = cmd =>
        {
            cmd.Transaction.Should().Be(syncTran);
            executedSql = cmd.CommandText;
            return true;
        };

        var provider = new PostgresDistributedLockProvider(
            syncTran,
            NullLogger<PostgresDistributedLockProvider>.Instance,
            new PostgresLockOptions { CommandTimeoutSeconds = 25 });

        var result = await provider.TryAcquireAsync("sync:try-acquire");

        result.IsSuccess.Should().BeTrue();
        executedSql.Should().Be("SELECT pg_try_advisory_xact_lock(@LockId);");
        syncConn.CommandsCreated.Should().ContainSingle(c => c.CommandTimeout == 25);
    }

    [Fact]
    public async Task SyncConnection_AcquireAsync_ExecutesSyncNonQueryAndReturnsSuccess()
    {
        var syncConn = new FakeSyncConnection();
        var syncTran = new FakeSyncTransaction(syncConn);
        var executedSql = string.Empty;

        syncConn.ExecuteNonQueryHandler = cmd =>
        {
            cmd.Transaction.Should().Be(syncTran);
            executedSql = cmd.CommandText;
            return 1;
        };

        var provider = new PostgresDistributedLockProvider(
            syncTran,
            NullLogger<PostgresDistributedLockProvider>.Instance,
            new PostgresLockOptions { CommandTimeoutSeconds = 25 });

        var result = await provider.AcquireAsync("sync:blocking-acquire");

        result.IsSuccess.Should().BeTrue();
        executedSql.Should().Be("SELECT pg_advisory_xact_lock(@LockId);");
        syncConn.CommandsCreated.Should().ContainSingle(c => c.CommandTimeout == 25);
    }

    #endregion

    #region Strongly Typed Handle Methods Tests

    [Fact]
    public async Task TryAcquireHandleAsync_ImmediateWhenSuccessful_ReturnsTypedHandle()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(true);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireHandleAsync("handle:try-immediate");

        result.IsSuccess.Should().BeTrue();
        result.Value.Should().BeAssignableTo<IDistributedLockHandle>();

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_ImmediateWhenFails_ReturnsError()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(false);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireHandleAsync("handle:try-fail");

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutWhenSuccessful_ReturnsTypedHandle()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(true);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireHandleAsync("handle:try-timeout", TimeSpan.FromSeconds(1));

        result.IsSuccess.Should().BeTrue();
        result.Value.Should().BeAssignableTo<IDistributedLockHandle>();

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutWhenFails_ReturnsError()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(false);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance,
            new PostgresLockOptions { InitialPollingInterval = TimeSpan.FromMilliseconds(5) });

        var result = await provider.TryAcquireHandleAsync("handle:try-timeout-fail", TimeSpan.FromMilliseconds(20));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    [Fact]
    public async Task AcquireHandleAsync_ImmediateWhenSuccessful_ReturnsTypedHandle()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) => Task.FromResult(1);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireHandleAsync("handle:acquire-immediate");

        result.IsSuccess.Should().BeTrue();
        result.Value.Should().BeAssignableTo<IDistributedLockHandle>();

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task AcquireHandleAsync_ImmediateWhenCanceled_ReturnsError()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var connection = new FakeDbConnection();
        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) => throw new OperationCanceledException(ct);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireHandleAsync("handle:acquire-cancel", cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task AcquireHandleAsync_WithTimeoutWhenSuccessful_ReturnsTypedHandle()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(true);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireHandleAsync("handle:acquire-timeout", TimeSpan.FromSeconds(1));

        result.IsSuccess.Should().BeTrue();
        result.Value.Should().BeAssignableTo<IDistributedLockHandle>();

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task AcquireHandleAsync_WithTimeoutWhenFails_ReturnsError()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(false);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance,
            new PostgresLockOptions { InitialPollingInterval = TimeSpan.FromMilliseconds(5) });

        var result = await provider.AcquireHandleAsync("handle:acquire-timeout-fail", TimeSpan.FromMilliseconds(20));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    #endregion

    #region Additional Branch Coverage Tests

    [Fact]
    public async Task SessionTryAcquireAsync_WithTimeoutWhenClosedConnection_OpensConnection()
    {
        var connection = new FakeDbConnection();
        connection.SetState(ConnectionState.Closed);

        connection.ExecuteScalarAsyncHandler = (cmd, ct) => Task.FromResult<object?>(true);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("orders:closed-polling", TimeSpan.FromSeconds(1));

        result.IsSuccess.Should().BeTrue();
        connection.OpenAsyncCallCount.Should().Be(1);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WithTimeoutWhenRemainingExpiresDuringLoop_BreaksAndReturnsTimeout()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = async (cmd, ct) =>
        {
            await Task.Delay(40, ct);
            return false;
        };

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("orders:remaining-expired", TimeSpan.FromMilliseconds(20));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WithTimeoutWhenOpenAsyncThrowsOperationCanceled_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var connection = new FakeDbConnection();
        connection.SetState(ConnectionState.Closed);
        connection.OpenAsyncHandler = ct => throw new OperationCanceledException(ct);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("orders:open-cancel", TimeSpan.FromSeconds(2), cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WithTimeoutWhenRemainingExpiresDuringLoop_BreaksAndReturnsTimeout()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteScalarAsyncHandler = async (cmd, ct) =>
        {
            await Task.Delay(40, ct);
            return false;
        };

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("xact:remaining-expired", TimeSpan.FromMilliseconds(20));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Timeout.Code);
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WithTimeoutWhenQueryThrowsOperationCanceled_ReturnsCanceled()
    {
        using var cts = new CancellationTokenSource();
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);

        connection.ExecuteScalarAsyncHandler = (cmd, ct) =>
        {
            cts.Cancel();
            throw new OperationCanceledException(cts.Token);
        };

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("xact:query-cancel", TimeSpan.FromSeconds(2), cts.Token);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
    }

    [Fact]
    public async Task SessionAcquireAsync_WhenCommandTimeoutSpecified_SetsCommandTimeout()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) => Task.FromResult(1);

        var options = new PostgresLockOptions { CommandTimeoutSeconds = 65 };
        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance,
            options);

        var result = await provider.AcquireAsync("orders:blocking-timeout-prop");

        result.IsSuccess.Should().BeTrue();
        connection.CommandsCreated.Should().ContainSingle(c => c.CommandTimeout == 65);
        await result.Value.DisposeAsync();
    }

    private sealed class FakeDeadlockException(string message) : System.Data.Common.DbException(message);

    [Fact]
    public async Task SessionAcquireAsync_WhenDeadlock40P01Occurs_ReturnsDeadlockVictim()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) => throw new FakeDeadlockException("deadlock detected (40P01)");

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("orders:deadlock-resource");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WhenDeadlock40P01Occurs_ReturnsDeadlockVictim()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => throw new FakeDeadlockException("deadlock detected (40P01)");

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("orders:deadlock-try");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task SessionTryAcquireAsync_WithTimeoutWhenDeadlock40P01Occurs_ReturnsDeadlockVictim()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => throw new FakeDeadlockException("deadlock detected (40P01)");

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("orders:deadlock-timeout", TimeSpan.FromSeconds(2));

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WhenDeadlock40P01Occurs_ReturnsDeadlockVictim()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => throw new FakeDeadlockException("deadlock detected (40P01)");

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("xact:deadlock-try");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task TransactionTryAcquireAsync_WithTimeoutWhenDeadlock40P01Occurs_ReturnsDeadlockVictim()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteScalarAsyncHandler = (cmd, ct) => throw new FakeDeadlockException("deadlock detected (40P01)");

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("xact:deadlock-timeout", TimeSpan.FromSeconds(2));

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task TransactionAcquireAsync_WhenDeadlock40P01Occurs_ReturnsDeadlockVictim()
    {
        var connection = new FakeDbConnection();
        var tran = new FakeDbTransaction(connection);
        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) => throw new FakeDeadlockException("deadlock detected (40P01)");

        var provider = new PostgresDistributedLockProvider(
            tran,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.AcquireAsync("xact:deadlock-acquire");

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.DeadlockVictim);
    }

    [Fact]
    public async Task TryAcquireAsync_WithInfiniteTimeSpan_RoutesToAcquireAsync()
    {
        var connection = new FakeDbConnection();
        connection.ExecuteNonQueryAsyncHandler = (cmd, ct) => Task.FromResult(1);

        var provider = new PostgresDistributedLockProvider(
            () => connection,
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var result = await provider.TryAcquireAsync("orders:infinite-resource", Timeout.InfiniteTimeSpan);

        result.IsSuccess.Should().BeTrue();
        await result.Value.DisposeAsync();
    }

    #endregion
}
