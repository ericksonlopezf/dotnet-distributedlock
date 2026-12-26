// Copyright © Erickson Lopez. MIT License.
using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace EricksonLopez.DistributedLock.Redis;

/// <summary>
/// Represents an acquired distributed lock backed by Redis.
/// </summary>
/// <remarks>
/// Releases the acquired Redis lock via atomic <c>ReleaseLua</c> compare-and-delete when disposed.
/// An optional keepalive background loop periodically renews the lock lease via atomic <c>RenewLua</c> until disposal.
/// </remarks>
public sealed class RedisDistributedLockHandle : IDistributedLockHandle
{
    private const string ProviderTag = "redis";

    private const string ReleaseLua =
        "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end";

    private const string RenewLua =
        "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end";

    private readonly IDatabase _database;
    private readonly RedisKey _key;
    private readonly RedisValue _lockValue;
    private readonly string _resourceId;
    private readonly long _lockId;
    private readonly long _expiryMilliseconds;
    private readonly ILogger _logger;
    private readonly long? _fencingToken;
    private readonly CancellationTokenSource _handleLostCts = new();
    private readonly CancellationTokenSource _disposalCts = new();
    private readonly long _startTimestamp = Stopwatch.GetTimestamp();
    private readonly Task? _keepaliveTask;
    private int _isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisDistributedLockHandle"/> class.
    /// </summary>
    /// <param name="database">The Redis database instance used to manage the lock.</param>
    /// <param name="key">The Redis key representing the locked resource.</param>
    /// <param name="lockValue">The unique value identifying the lock ownership token.</param>
    /// <param name="resourceId">The unique identifier of the resource associated with the lock.</param>
    /// <param name="expiry">The lease duration for the lock.</param>
    /// <param name="logger">The logger used to record diagnostic and telemetry information.</param>
    /// <param name="keepaliveCadence">The cadence for renewing the lock lease, or <see langword="null"/> to disable keepalive renewal.</param>
    /// <param name="fencingToken">The monotonic fencing token associated with this lock lease, if any.</param>
    /// <exception cref="ArgumentNullException"><paramref name="database"/>, <paramref name="resourceId"/>, or <paramref name="logger"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="expiry"/> is less than 1 millisecond.</exception>
    public RedisDistributedLockHandle(
        IDatabase database,
        RedisKey key,
        RedisValue lockValue,
        string resourceId,
        TimeSpan expiry,
        ILogger logger,
        TimeSpan? keepaliveCadence = null,
        long? fencingToken = null)
    {
        _database = database ?? throw new ArgumentNullException(nameof(database));
        _key = key;
        _lockValue = lockValue;
        _resourceId = resourceId ?? throw new ArgumentNullException(nameof(resourceId));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _fencingToken = fencingToken;

        var expiryMs = (long)expiry.TotalMilliseconds;
        if (expiryMs < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(expiry), expiry, "Lease expiry must be at least 1 millisecond.");
        }

        _expiryMilliseconds = expiryMs;
        _lockId = DistributedLockExtensions.ComputeDeterministicLockId(resourceId);

        if (keepaliveCadence.HasValue && keepaliveCadence.Value > TimeSpan.Zero)
        {
            _keepaliveTask = Task.Run(() => RunKeepaliveLoopAsync(keepaliveCadence.Value, _disposalCts.Token));
        }
    }

    /// <inheritdoc />
    public string ResourceId => _resourceId;

    /// <inheritdoc />
    public long LockId => _lockId;

    /// <inheritdoc />
    public CancellationToken HandleLostToken => _handleLostCts.Token;

    /// <inheritdoc />
    public long? FencingToken => _fencingToken;

    private async Task RunKeepaliveLoopAsync(TimeSpan cadence, CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(cadence);
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                try
                {
                    var evalResult = await _database.ScriptEvaluateAsync(
                        RenewLua,
                        [_key],
                        [_lockValue, _expiryMilliseconds],
                        CommandFlags.DemandMaster)
                        .ConfigureAwait(false);

                    var result = (int)evalResult;
                    if (result == 0)
                    {
                        _logger.LogWarning("Redis lock lease renewal failed for resource '{ResourceId}'. Lock was lost.", _resourceId);
                        SafeCancelHandleLost();
                        DistributedLockMetrics.RecordLockLost(_resourceId, _lockId, ProviderTag);
                        break;
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Redis lock renewal error for resource '{ResourceId}'. Triggering HandleLostToken.", _resourceId);
                    SafeCancelHandleLost();
                    DistributedLockMetrics.RecordLockLost(_resourceId, _lockId, ProviderTag);
                    break;
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Clean disposal
        }
    }

    private void SafeCancelHandleLost()
    {
        if (Interlocked.CompareExchange(ref _isDisposed, 0, 0) != 0)
        {
            return;
        }

        try
        {
            _handleLostCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // CTS already disposed during teardown
        }
    }

    /// <summary>
    /// Asynchronously stops the keepalive monitor and releases the Redis distributed lock key when still owned by this handle.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; subsequent calls complete immediately.
    /// </remarks>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) lock release operation.</returns>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
        {
            return;
        }

        try
        {
            _disposalCts.Cancel();

            if (_keepaliveTask is not null)
            {
                try
                {
                    await _keepaliveTask.ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // Ignore keepalive cancellation exceptions during disposal
                }
            }
        }
        finally
        {
            _disposalCts.Dispose();

            try
            {
                await _database.ScriptEvaluateAsync(ReleaseLua, [_key], [_lockValue], CommandFlags.DemandMaster).ConfigureAwait(false);
                if (_logger.IsEnabled(LogLevel.Debug))
                {
                    _logger.LogDebug("Released Redis lock for resource '{ResourceId}'.", _resourceId);
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error releasing Redis lock for resource '{ResourceId}'.", _resourceId);
            }
            finally
            {
                DistributedLockMetrics.RecordHoldDuration(_resourceId, DistributedLockMetrics.LockTypeSession, Stopwatch.GetElapsedTime(_startTimestamp).TotalMilliseconds, ProviderTag);
            }
        }
    }
}
