// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace EricksonLopez.DistributedLock.PostgreSql;

/// <summary>
/// Provides distributed locks backed by PostgreSQL advisory locking functions.
/// Supports both transaction-bound locks and session-level locks with deterministic handle lifecycle.
/// </summary>
/// <remarks>
/// <para>
/// Preconditions and Determinism: <c>resourceId</c> is hashed deterministically via SHA-256 to a signed 64-bit key
/// matching <see cref="PostgresAdvisoryTransactionLock.ComputeLockKey(string)"/> so session and transaction locks share
/// the exact same advisory lock namespace.
/// </para>
/// <para>
/// Consistency Boundary and Failure Model: Locks are serialized within the connected PostgreSQL primary instance's
/// in-memory lock table (not replicated to read replicas). Contention, timeouts, cancellations, connection drops, and
/// PostgreSQL deadlocks (<c>40P01</c>) surface explicitly via <see cref="DistributedLockErrors"/>.
/// PostgreSQL advisory locks do not emit monotonic fencing tokens (<see cref="IDistributedLockHandle.FencingToken"/> is <see langword="null"/>).
/// </para>
/// <para>
/// PgBouncer / Connection Pooler Incompatibility: Session-level advisory locks (<c>pg_advisory_lock</c>)
/// are bound directly to the backend PostgreSQL server process (<c>backend_pid</c>). When using connection poolers like
/// PgBouncer in <c>pool_mode = transaction</c> or <c>pool_mode = statement</c>, subsequent queries are multiplexed across
/// different physical server processes, which can cause session locks to leak or become inaccessible from the original client connection.
/// </para>
/// <para>
/// When operating behind PgBouncer with transaction-level pooling, always use transaction-scoped locks
/// (<see cref="PostgresTransactionLockExtensions.TryAcquireInTransactionAsync(System.Data.IDbTransaction, string, Microsoft.Extensions.Logging.ILogger, System.Threading.CancellationToken)"/>
/// or <see cref="PostgresAdvisoryTransactionLock"/>) or connect to a dedicated pool configured with <c>pool_mode = session</c>.
/// </para>
/// <para>
/// Lease and Keepalive Semantics: Session locks have no server-side TTL and remain held until explicit unlock or
/// backend connection termination; optional keepalive probes (<c>SELECT 1</c>) detect dead TCP sockets and cancel
/// <see cref="IDistributedLockHandle.HandleLostToken"/>. Transaction-scoped locks release atomically upon <c>COMMIT</c> or <c>ROLLBACK</c>.
/// </para>
/// </remarks>
public sealed class PostgresDistributedLockProvider : IDistributedLockProvider
{
    private const string ProviderTag = "postgresql";

    private readonly IDbTransaction? _transaction;
    private readonly IDbConnection? _connection;
    private readonly Func<DbConnection>? _connectionFactory;
    private readonly ILogger<PostgresDistributedLockProvider> _logger;
    private readonly PostgresLockOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgresDistributedLockProvider"/> class using an active database transaction for transaction-bound locks.
    /// </summary>
    /// <param name="transaction">The active database transaction to which advisory locks will be bound.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">The configuration options for lock acquisition and keepalive.</param>
    /// <exception cref="ArgumentNullException"><paramref name="transaction"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The connection associated with <paramref name="transaction"/> is <see langword="null"/> or closed.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public PostgresDistributedLockProvider(
        IDbTransaction transaction,
        ILogger<PostgresDistributedLockProvider> logger,
        PostgresLockOptions? options = null)
    {
        _transaction = transaction ?? throw new ArgumentNullException(nameof(transaction));
        _connection = transaction.Connection ?? throw new ArgumentException("The transaction connection is null or closed.", nameof(transaction));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new PostgresLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgresDistributedLockProvider"/> class using a connection factory for dedicated sessions.
    /// </summary>
    /// <param name="connectionFactory">The delegate producing dedicated database connections per lock handle.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">The configuration options for lock acquisition and keepalive.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public PostgresDistributedLockProvider(
        Func<DbConnection> connectionFactory,
        ILogger<PostgresDistributedLockProvider> logger,
        PostgresLockOptions? options = null)
    {
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new PostgresLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="PostgresDistributedLockProvider"/> class configured via options snapshot.
    /// </summary>
    /// <param name="connectionFactory">The delegate producing dedicated database connections per lock handle.</param>
    /// <param name="logger">The logger used for recording diagnostic and lifecycle events.</param>
    /// <param name="options">The configuration options accessor.</param>
    /// <exception cref="ArgumentNullException"><paramref name="connectionFactory"/> or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public PostgresDistributedLockProvider(
        Func<DbConnection> connectionFactory,
        ILogger<PostgresDistributedLockProvider> logger,
        IOptions<PostgresLockOptions> options)
        : this(connectionFactory, logger, options?.Value)
    {
    }

    /// <inheritdoc />
    public async Task<Result<IAsyncDisposable>> TryAcquireAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await TryAcquireHandleAsync(resourceId, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <inheritdoc />
    public async Task<Result<IAsyncDisposable>> TryAcquireAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await TryAcquireHandleAsync(resourceId, timeout, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <inheritdoc />
    public async Task<Result<IAsyncDisposable>> AcquireAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await AcquireHandleAsync(resourceId, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <summary>
    /// Acquires a distributed lock for the specified resource, blocking until granted or timeout expires.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="timeout">The maximum duration to wait for the lock. Pass <see cref="Timeout.InfiniteTimeSpan"/> for native blocking.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>
    /// A task representing the asynchronous operation. The task result contains a <see cref="Result{T}"/>
    /// with an <see cref="IAsyncDisposable"/> handle if acquired; otherwise, the acquisition error.
    /// </returns>
    public async Task<Result<IAsyncDisposable>> AcquireAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        var handleResult = await AcquireHandleAsync(resourceId, timeout, cancellationToken).ConfigureAwait(false);
        return handleResult.IsSuccess
            ? Result<IAsyncDisposable>.Success(handleResult.Value)
            : Result<IAsyncDisposable>.Failure(handleResult.Error);
    }

    /// <inheritdoc cref="IDistributedLockProvider.TryAcquireHandleAsync(string, CancellationToken)" />
    public async Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        var lockId = GenerateLockId(resourceId);
        var startTimestamp = Stopwatch.GetTimestamp();

        if (_connectionFactory is not null)
        {
            var connection = _connectionFactory();
            var ownershipTransferred = false;
            try
            {
                if (connection.State != ConnectionState.Open)
                {
                    await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
                }

                var acquired = await ExecuteTryAdvisoryLockAsync(connection, "SELECT pg_try_advisory_lock(@LockId);", lockId, cancellationToken).ConfigureAwait(false);
                var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

                if (acquired)
                {
                    ownershipTransferred = true;
                    _logger.LogInformation("Successfully acquired session-level advisory lock for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                    return Result<IDistributedLockHandle>.Success(
                        new PostgresAdvisoryLockHandle(connection, lockId, resourceId, _logger, _options.KeepaliveCadence, _options.CommandTimeoutSeconds));
                }

                _logger.LogDebug("Session-level advisory lock for resource '{ResourceId}' is currently held by another process.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAlreadyHeld, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAlreadyHeld, elapsedMs, ProviderTag);
                return DistributedLockErrors.LockAlreadyHeld;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
                return DistributedLockErrors.Canceled;
            }
            catch (Exception ex)
            {
                if (IsDeadlockException(ex))
                {
                    _logger.LogWarning(ex, "PostgreSQL advisory lock acquisition aborted as deadlock victim (40P01) for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
                    return DistributedLockErrors.DeadlockVictim;
                }

                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusError, ProviderTag);
                _logger.LogError(ex, "Unexpected error acquiring session-level advisory lock for resource '{ResourceId}'.", resourceId);
                throw;
            }
            finally
            {
                if (!ownershipTransferred)
                {
                    await connection.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        EnsureActiveTransaction();

        try
        {
            var xactAcquired = await ExecuteTryAdvisoryLockAsync(_connection!, "SELECT pg_try_advisory_xact_lock(@LockId);", lockId, cancellationToken).ConfigureAwait(false);
            var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

            if (xactAcquired)
            {
                _logger.LogInformation("Successfully acquired transaction-bound advisory lock for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                return Result<IDistributedLockHandle>.Success(new NoOpAsyncDisposable(resourceId, lockId));
            }

            _logger.LogDebug("Transaction-bound advisory lock for resource '{ResourceId}' is currently held by another process.", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAlreadyHeld, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAlreadyHeld, elapsedMs, ProviderTag);
            return DistributedLockErrors.LockAlreadyHeld;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        catch (Exception ex)
        {
            if (IsDeadlockException(ex))
            {
                _logger.LogWarning(ex, "PostgreSQL transaction-bound advisory lock acquisition aborted as deadlock victim (40P01) for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
                return DistributedLockErrors.DeadlockVictim;
            }

            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusError, ProviderTag);
            _logger.LogError(ex, "Unexpected error acquiring transaction-bound advisory lock for resource '{ResourceId}'.", resourceId);
            throw;
        }
    }

    /// <inheritdoc cref="IDistributedLockProvider.TryAcquireHandleAsync(string, TimeSpan, CancellationToken)" />
    public async Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        DistributedLockExtensions.ValidateResourceId(resourceId);
        DistributedLockExtensions.ValidateTimeout(timeout);

        if (timeout == Timeout.InfiniteTimeSpan)
        {
            return await AcquireHandleAsync(resourceId, cancellationToken).ConfigureAwait(false);
        }

        var scopeTag = _connectionFactory is not null ? "session" : "transaction";
        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, scopeTag, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var lockId = GenerateLockId(resourceId);
        var startTimestamp = Stopwatch.GetTimestamp();
        var currentIntervalMs = _options.InitialPollingInterval.TotalMilliseconds;

        using var deadlineCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (timeout > TimeSpan.Zero && timeout <= TimeSpan.FromMilliseconds(int.MaxValue))
        {
            deadlineCts.CancelAfter(timeout);
        }

        var attemptToken = deadlineCts.Token;

        if (_connectionFactory is not null)
        {
            try
            {
                do
                {
                    var connection = _connectionFactory();
                    var ownershipTransferred = false;
                    try
                    {
                        if (connection.State != ConnectionState.Open)
                        {
                            await connection.OpenAsync(attemptToken).ConfigureAwait(false);
                        }

                        var acquired = await ExecuteTryAdvisoryLockAsync(connection, "SELECT pg_try_advisory_lock(@LockId);", lockId, attemptToken).ConfigureAwait(false);
                        if (acquired)
                        {
                            var elapsed = Stopwatch.GetElapsedTime(startTimestamp);
                            ownershipTransferred = true;
                            if (_logger.IsEnabled(LogLevel.Information))
                            {
                                _logger.LogInformation("Successfully acquired session-level advisory lock for resource '{ResourceId}' after polling ({ElapsedMs} ms).", resourceId, (long)elapsed.TotalMilliseconds);
                            }

                            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, elapsed.TotalMilliseconds, ProviderTag);
                            return Result<IDistributedLockHandle>.Success(
                                new PostgresAdvisoryLockHandle(connection, lockId, resourceId, _logger, _options.KeepaliveCadence, _options.CommandTimeoutSeconds));
                        }
                    }
                    finally
                    {
                        if (!ownershipTransferred)
                        {
                            await connection.DisposeAsync().ConfigureAwait(false);
                        }
                    }

                    var remaining = timeout - Stopwatch.GetElapsedTime(startTimestamp);
                    if (remaining <= TimeSpan.Zero)
                    {
                        break;
                    }

                    var delay = CalculateJitteredDelay(currentIntervalMs, _options.JitterRatio, remaining);
                    currentIntervalMs = Math.Min(currentIntervalMs * 2.0, _options.MaxPollingInterval.TotalMilliseconds);
                    await Task.Delay(delay, attemptToken).ConfigureAwait(false);
                }
                while (true);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
                return DistributedLockErrors.Canceled;
            }
            catch (OperationCanceledException) when (deadlineCts.IsCancellationRequested)
            {
                // Deadline expired during slow connection open, query, or delay.
            }
            catch (Exception ex)
            {
                if (IsDeadlockException(ex))
                {
                    _logger.LogWarning(ex, "PostgreSQL advisory lock acquisition aborted as deadlock victim (40P01) for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
                    return DistributedLockErrors.DeadlockVictim;
                }

                _logger.LogError(ex, "Error during polling acquisition of session-level advisory lock for resource '{ResourceId}'.", resourceId);
                throw;
            }

            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusTimeout, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusTimeout, Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds, ProviderTag);
            return DistributedLockErrors.Timeout;
        }

        EnsureActiveTransaction();

        try
        {
            do
            {
                var acquired = await ExecuteTryAdvisoryLockAsync(_connection!, "SELECT pg_try_advisory_xact_lock(@LockId);", lockId, attemptToken).ConfigureAwait(false);
                if (acquired)
                {
                    var elapsed = Stopwatch.GetElapsedTime(startTimestamp);
                    if (_logger.IsEnabled(LogLevel.Information))
                    {
                        _logger.LogInformation("Successfully acquired transaction-bound advisory lock for resource '{ResourceId}' after polling ({ElapsedMs} ms).", resourceId, (long)elapsed.TotalMilliseconds);
                    }

                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsed.TotalMilliseconds, ProviderTag);
                    return Result<IDistributedLockHandle>.Success(new NoOpAsyncDisposable(resourceId, lockId));
                }

                var remaining = timeout - Stopwatch.GetElapsedTime(startTimestamp);
                if (remaining <= TimeSpan.Zero)
                {
                    break;
                }

                var delay = CalculateJitteredDelay(currentIntervalMs, _options.JitterRatio, remaining);
                currentIntervalMs = Math.Min(currentIntervalMs * 2.0, _options.MaxPollingInterval.TotalMilliseconds);
                await Task.Delay(delay, attemptToken).ConfigureAwait(false);
            }
            while (true);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        catch (OperationCanceledException) when (deadlineCts.IsCancellationRequested)
        {
            // Deadline expired.
        }
        catch (Exception ex)
        {
            if (IsDeadlockException(ex))
            {
                _logger.LogWarning(ex, "PostgreSQL transaction-bound advisory lock acquisition aborted as deadlock victim (40P01) for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
                return DistributedLockErrors.DeadlockVictim;
            }

            _logger.LogError(ex, "Error during polling acquisition of transaction-bound advisory lock for resource '{ResourceId}'.", resourceId);
            throw;
        }

        DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusTimeout, ProviderTag);
        DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusTimeout, Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds, ProviderTag);
        return DistributedLockErrors.Timeout;
    }

    /// <inheritdoc cref="IDistributedLockProvider.AcquireHandleAsync(string, CancellationToken)" />
    public async Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        var lockId = GenerateLockId(resourceId);
        var startTimestamp = Stopwatch.GetTimestamp();

        if (_connectionFactory is not null)
        {
            var connection = _connectionFactory();
            var ownershipTransferred = false;
            try
            {
                if (connection.State != ConnectionState.Open)
                {
                    await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
                }

                await ExecuteBlockingAdvisoryLockAsync(connection, "SELECT pg_advisory_lock(@LockId);", lockId, cancellationToken).ConfigureAwait(false);

                var elapsed = Stopwatch.GetElapsedTime(startTimestamp);
                ownershipTransferred = true;
                if (_logger.IsEnabled(LogLevel.Information))
                {
                    _logger.LogInformation("Successfully acquired blocking session-level advisory lock for resource '{ResourceId}' (Wait: {ElapsedMs} ms).", resourceId, (long)elapsed.TotalMilliseconds);
                }

                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, elapsed.TotalMilliseconds, ProviderTag);

                return Result<IDistributedLockHandle>.Success(
                    new PostgresAdvisoryLockHandle(connection, lockId, resourceId, _logger, _options.KeepaliveCadence, _options.CommandTimeoutSeconds));
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
                return DistributedLockErrors.Canceled;
            }
            catch (Exception ex)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
                    return DistributedLockErrors.Canceled;
                }

                if (IsDeadlockException(ex))
                {
                    _logger.LogWarning(ex, "PostgreSQL advisory lock acquisition aborted as deadlock victim (40P01) for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
                    return DistributedLockErrors.DeadlockVictim;
                }

                _logger.LogError(ex, "Failed while blocking for session-level advisory lock on resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusError, ProviderTag);
                throw;
            }
            finally
            {
                if (!ownershipTransferred)
                {
                    await connection.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        EnsureActiveTransaction();

        try
        {
            await ExecuteBlockingAdvisoryLockAsync(_connection!, "SELECT pg_advisory_xact_lock(@LockId);", lockId, cancellationToken).ConfigureAwait(false);

            var elapsed = Stopwatch.GetElapsedTime(startTimestamp);
            if (_logger.IsEnabled(LogLevel.Information))
            {
                _logger.LogInformation("Successfully acquired blocking transaction-bound advisory lock for resource '{ResourceId}' (Wait: {ElapsedMs} ms).", resourceId, (long)elapsed.TotalMilliseconds);
            }

            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, ProviderTag);
            DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusAcquired, elapsed.TotalMilliseconds, ProviderTag);

            return Result<IDistributedLockHandle>.Success(new NoOpAsyncDisposable(resourceId, lockId));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        catch (Exception ex)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusCanceled, ProviderTag);
                return DistributedLockErrors.Canceled;
            }

            if (IsDeadlockException(ex))
            {
                _logger.LogWarning(ex, "PostgreSQL transaction-bound advisory lock acquisition aborted as deadlock victim (40P01) for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusDeadlockVictim, ProviderTag);
                return DistributedLockErrors.DeadlockVictim;
            }

            _logger.LogError(ex, "Failed while blocking for transaction-bound advisory lock on resource '{ResourceId}'.", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeTransaction, DistributedLockMetrics.StatusError, ProviderTag);
            throw;
        }
    }

    /// <inheritdoc cref="IDistributedLockProvider.AcquireHandleAsync(string, TimeSpan, CancellationToken)" />
    public Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
        => TryAcquireHandleAsync(resourceId, timeout, cancellationToken);

    /// <summary>
    /// Generates a deterministic 64-bit integer identifier from a string resource key.
    /// </summary>
    /// <remarks>
    /// Uses SHA-256 to ensure uniform distribution across the entire signed 64-bit space.
    /// The first 8 bytes of the SHA-256 digest are read as a signed 64-bit integer using
    /// little-endian byte order (<see cref="System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian"/>).
    /// </remarks>
    /// <param name="resourceId">The unique identifier of the resource to convert.</param>
    /// <returns>A signed 64-bit integer suitable for PostgreSQL advisory lock functions.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="resourceId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="resourceId"/> is empty or contains only white space.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="resourceId"/> exceeds <see cref="DistributedLockExtensions.MaxResourceIdByteLength"/> UTF-8 bytes.</exception>
    public static long GenerateLockId(string resourceId)
    {
        DistributedLockExtensions.ValidateResourceId(resourceId);
        return DistributedLockExtensions.ComputeDeterministicLockId(resourceId);
    }

    private void EnsureActiveTransaction()
    {
        if (_transaction is null || _transaction.Connection is null)
        {
            throw new InvalidOperationException(
                "Transaction-bound advisory locks (pg_advisory_xact_lock) require an active IDbTransaction to prevent immediate release under PostgreSQL autocommit mode. " +
                "Pass an active IDbTransaction to PostgresDistributedLockProvider, use PostgresTransactionLockExtensions.TryAcquireInTransactionAsync, or provide a connectionFactory for session-level locks.");
        }
    }

    private static TimeSpan CalculateJitteredDelay(double baseIntervalMs, double jitterRatio, TimeSpan remainingTimeout)
    {
        var clampedRatio = Math.Clamp(jitterRatio, 0.0, 1.0);
        var jitterFactor = 1.0 + (Random.Shared.NextDouble() * 2.0 - 1.0) * clampedRatio;
        var calculatedMs = Math.Max(1.0, baseIntervalMs * jitterFactor);
        var boundedMs = Math.Min(calculatedMs, remainingTimeout.TotalMilliseconds);
        return TimeSpan.FromMilliseconds(boundedMs);
    }

    private async Task<bool> ExecuteTryAdvisoryLockAsync(
        IDbConnection connection,
        string sql,
        long lockId,
        CancellationToken cancellationToken)
    {
        if (connection is DbConnection dbConnection)
        {
            await using var cmd = dbConnection.CreateCommand();
            if (_transaction is DbTransaction dbTran)
            {
                cmd.Transaction = dbTran;
            }

            cmd.CommandText = sql;
            var param = cmd.CreateParameter();
            param.ParameterName = "@LockId";
            param.Value = lockId;
            cmd.Parameters.Add(param);

            if (_options.CommandTimeoutSeconds.HasValue)
            {
                cmd.CommandTimeout = _options.CommandTimeoutSeconds.Value;
            }

            var scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return scalar is true;
        }

        using var syncCmd = connection.CreateCommand();
        if (_transaction is not null)
        {
            syncCmd.Transaction = _transaction;
        }

        syncCmd.CommandText = sql;
        var syncParam = syncCmd.CreateParameter();
        syncParam.ParameterName = "@LockId";
        syncParam.Value = lockId;
        syncCmd.Parameters.Add(syncParam);

        if (_options.CommandTimeoutSeconds.HasValue)
        {
            syncCmd.CommandTimeout = _options.CommandTimeoutSeconds.Value;
        }

        if (syncCmd is DbCommand dbCmd)
        {
            var scalar = await dbCmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return scalar is true;
        }

        var result = await Task.Run(() => syncCmd.ExecuteScalar(), cancellationToken).ConfigureAwait(false);
        return result is true;
    }

    private async Task ExecuteBlockingAdvisoryLockAsync(
        IDbConnection connection,
        string sql,
        long lockId,
        CancellationToken cancellationToken)
    {
        if (connection is DbConnection dbConnection)
        {
            await using var cmd = dbConnection.CreateCommand();
            if (_transaction is DbTransaction dbTran)
            {
                cmd.Transaction = dbTran;
            }

            cmd.CommandText = sql;
            var param = cmd.CreateParameter();
            param.ParameterName = "@LockId";
            param.Value = lockId;
            cmd.Parameters.Add(param);
            cmd.CommandTimeout = _options.CommandTimeoutSeconds ?? 0;

            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        using var syncCmd = connection.CreateCommand();
        if (_transaction is not null)
        {
            syncCmd.Transaction = _transaction;
        }

        syncCmd.CommandText = sql;
        var syncParam = syncCmd.CreateParameter();
        syncParam.ParameterName = "@LockId";
        syncParam.Value = lockId;
        syncCmd.Parameters.Add(syncParam);
        syncCmd.CommandTimeout = _options.CommandTimeoutSeconds ?? 0;

        if (syncCmd is DbCommand dbCmd)
        {
            await dbCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        await Task.Run(() => syncCmd.ExecuteNonQuery(), cancellationToken).ConfigureAwait(false);
    }

    internal static bool IsDeadlockException(Exception ex)
    {
        if (ex is DbException dbEx)
        {
            if (string.Equals(dbEx.SqlState, "40P01", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            if (dbEx.Data["SqlState"] is "40P01")
            {
                return true;
            }
        }

        return ex.Message.Contains("40P01", StringComparison.OrdinalIgnoreCase)
            || ex.Message.Contains("deadlock detected", StringComparison.OrdinalIgnoreCase);
    }
}
