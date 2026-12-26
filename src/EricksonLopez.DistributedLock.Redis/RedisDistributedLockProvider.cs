// Copyright © Erickson Lopez. MIT License.
using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace EricksonLopez.DistributedLock.Redis;

/// <summary>
/// Provides distributed locking capabilities backed by a single Redis master or Redis Cluster hash-slot via <c>StackExchange.Redis</c>.
/// </summary>
/// <remarks>
/// <para>
/// Consistency Boundary and Fencing Model: Ownership leases use <c>SET NX PX</c> plus atomic Lua compare-and-extend
/// (<c>PEXPIRE</c>) and compare-and-delete (<c>DEL</c>) scripts pinned to the primary master (<see cref="CommandFlags.DemandMaster"/>).
/// <see cref="RedisDistributedLockHandle"/> exposes an optional <see cref="IDistributedLockHandle.FencingToken"/> constructor parameter
/// (<see langword="null"/> by default on <see cref="RedisDistributedLockProvider"/>).
/// </para>
/// <para>
/// Redis Lease Expiration and Async Replication Notice: Redis distributed locks rely on TTL expiration (<c>SET NX PX</c>)
/// pinned to the primary master (<see cref="CommandFlags.DemandMaster"/>). If an application process experiences a stop-the-world
/// GC pause exceeding <see cref="RedisLockOptions.DefaultExpiry"/>, or if an asynchronous primary-to-replica failover occurs before
/// the lock key replicates to the promoted replica, another node can acquire the same lock key.
/// </para>
/// <para>
/// Configure <see cref="RedisLockOptions.KeepaliveCadence"/> strictly below <see cref="RedisLockOptions.DefaultExpiry"/>,
/// link in-flight work to <see cref="IDistributedLockHandle.HandleLostToken"/>, and validate <see cref="IDistributedLockHandle.FencingToken"/>
/// atomically in downstream ACID storage (distinct from optimistic concurrency in <c>EricksonLopez.Concurrency</c>).
/// </para>
/// </remarks>
public sealed class RedisDistributedLockProvider : IDistributedLockProvider
{
    private const string ProviderTag = "redis";

    private readonly IConnectionMultiplexer _multiplexer;
    private readonly ILogger<RedisDistributedLockProvider> _logger;
    private readonly RedisLockOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisDistributedLockProvider"/> class.
    /// </summary>
    /// <param name="multiplexer">The connection multiplexer used to communicate with Redis.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">The configuration options for this provider, or <see langword="null"/> to use default options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="multiplexer"/> or <paramref name="logger"/> is <see langword="null"/>, or <see cref="RedisLockOptions.KeyPrefix"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public RedisDistributedLockProvider(
        IConnectionMultiplexer multiplexer,
        ILogger<RedisDistributedLockProvider> logger,
        RedisLockOptions? options = null)
    {
        _multiplexer = multiplexer ?? throw new ArgumentNullException(nameof(multiplexer));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _options = options ?? new RedisLockOptions();
        _options.Validate();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisDistributedLockProvider"/> class configured via <see cref="IOptions{TOptions}"/>.
    /// </summary>
    /// <param name="multiplexer">The connection multiplexer used to communicate with Redis.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="options">The options accessor containing provider configuration options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="multiplexer"/> or <paramref name="logger"/> is <see langword="null"/>, or <see cref="RedisLockOptions.KeyPrefix"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="options"/> contains invalid settings.</exception>
    public RedisDistributedLockProvider(
        IConnectionMultiplexer multiplexer,
        ILogger<RedisDistributedLockProvider> logger,
        IOptions<RedisLockOptions> options)
        : this(multiplexer, logger, options?.Value)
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
    /// Acquires a distributed lock for the specified resource, waiting until granted or timeout expires.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource to lock.</param>
    /// <param name="timeout">The maximum duration to wait for the lock.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>A result containing an <see cref="IAsyncDisposable"/> handle if acquired; otherwise, the acquisition error.</returns>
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

    /// <inheritdoc />
    public async Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        DistributedLockExtensions.ValidateResourceId(resourceId);
        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var startTimestamp = Stopwatch.GetTimestamp();
        try
        {
            var handle = await TryAcquireSingleProbeAsync(resourceId).ConfigureAwait(false);
            var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;

            if (handle is not null)
            {
                _logger.LogInformation("Successfully acquired Redis lock for resource '{ResourceId}'.", resourceId);
                DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, elapsedMs, ProviderTag);
                return Result<IDistributedLockHandle>.Success(handle);
            }

            _logger.LogDebug("Redis lock for resource '{ResourceId}' is currently held.", resourceId);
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
            _logger.LogError(ex, "Unexpected error acquiring Redis lock for resource '{ResourceId}'.", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusError, ProviderTag);
            throw;
        }
    }

    /// <inheritdoc />
    public Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        DistributedLockExtensions.ValidateResourceId(resourceId);
        DistributedLockExtensions.ValidateTimeout(timeout);
        return PollAcquireAsync(resourceId, timeout, cancellationToken);
    }

    /// <inheritdoc />
    public Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        CancellationToken cancellationToken = default)
    {
        DistributedLockExtensions.ValidateResourceId(resourceId);
        return PollAcquireAsync(resourceId, Timeout.InfiniteTimeSpan, cancellationToken);
    }

    /// <inheritdoc cref="IDistributedLockProvider.AcquireHandleAsync(string, TimeSpan, CancellationToken)" />
    public Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
        => TryAcquireHandleAsync(resourceId, timeout, cancellationToken);

    private async Task<RedisDistributedLockHandle?> TryAcquireSingleProbeAsync(
        string resourceId)
    {
        var db = _multiplexer.GetDatabase();
        var key = (RedisKey)(_options.KeyPrefix + resourceId);
        var token = (RedisValue)Guid.CreateVersion7().ToString("N");

        var acquired = await db.StringSetAsync(key, token, _options.DefaultExpiry, When.NotExists, CommandFlags.DemandMaster).ConfigureAwait(false);
        if (!acquired)
        {
            return null;
        }

        var effectiveCadence = _options.KeepaliveCadence;
        if (effectiveCadence.HasValue && effectiveCadence.Value >= _options.DefaultExpiry)
        {
            effectiveCadence = TimeSpan.FromTicks(_options.DefaultExpiry.Ticks / 3);
        }

        return new RedisDistributedLockHandle(db, key, token, resourceId, _options.DefaultExpiry, _logger, effectiveCadence);
    }

    private async Task<Result<IDistributedLockHandle>> PollAcquireAsync(
        string resourceId,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }

        var isBounded = timeout != Timeout.InfiniteTimeSpan;
        var startTimestamp = Stopwatch.GetTimestamp();
        var currentIntervalMs = _options.RetryInterval > TimeSpan.Zero
            ? _options.RetryInterval.TotalMilliseconds
            : 50.0;
        var maxIntervalMs = Math.Max(currentIntervalMs, _options.MaxRetryInterval.TotalMilliseconds);

        try
        {
            do
            {
                var handle = await TryAcquireSingleProbeAsync(resourceId).ConfigureAwait(false);
                if (handle is not null)
                {
                    var acquiredElapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                    _logger.LogInformation("Successfully acquired Redis lock for resource '{ResourceId}'.", resourceId);
                    DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, ProviderTag);
                    DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, acquiredElapsedMs, ProviderTag);
                    return Result<IDistributedLockHandle>.Success(handle);
                }

                if (isBounded)
                {
                    var remaining = timeout - Stopwatch.GetElapsedTime(startTimestamp);
                    if (remaining <= TimeSpan.Zero)
                    {
                        break;
                    }

                    var boundedDelay = ComputeNextBackoffDelay(ref currentIntervalMs, maxIntervalMs, remaining);
                    await Task.Delay(boundedDelay, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    var unboundedDelay = ComputeNextBackoffDelay(ref currentIntervalMs, maxIntervalMs, Timeout.InfiniteTimeSpan);
                    await Task.Delay(unboundedDelay, cancellationToken).ConfigureAwait(false);
                }
            }
            while (!isBounded || Stopwatch.GetElapsedTime(startTimestamp) < timeout);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusCanceled, ProviderTag);
            return DistributedLockErrors.Canceled;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unexpected error acquiring Redis lock for resource '{ResourceId}'.", resourceId);
            DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusError, ProviderTag);
            throw;
        }

        var timeoutElapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
        DistributedLockMetrics.RecordAcquisition(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusTimeout, ProviderTag);
        DistributedLockMetrics.RecordWaitDuration(resourceId, DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusTimeout, timeoutElapsedMs, ProviderTag);
        return DistributedLockErrors.Timeout;
    }

    private TimeSpan ComputeNextBackoffDelay(ref double currentIntervalMs, double maxIntervalMs, TimeSpan remaining)
    {
        var delayMs = currentIntervalMs;
        if (_options.BackoffJitter)
        {
            delayMs *= 0.75 + (Random.Shared.NextDouble() * 0.5);
        }

        currentIntervalMs = Math.Min(currentIntervalMs * 2.0, maxIntervalMs);

        if (remaining != Timeout.InfiniteTimeSpan && delayMs > remaining.TotalMilliseconds)
        {
            delayMs = remaining.TotalMilliseconds;
        }

        delayMs = Math.Max(1.0, delayMs);
        return TimeSpan.FromMilliseconds(delayMs);
    }
}
