// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.DistributedLock.Abstractions;

/// <summary>
/// Represents a composite distributed lock handle holding multiple underlying resource locks acquired in canonical order.
/// </summary>
public sealed class CompositeDistributedLockHandle : IDistributedLockHandle
{
    private static readonly Action<object?> CancelCompositeAction = static state =>
    {
        try
        {
            ((CancellationTokenSource)state!).Cancel();
        }
        catch (ObjectDisposedException)
        {
            // Ignore late callbacks during teardown.
        }
    };

    private readonly IReadOnlyList<IDistributedLockHandle> _handles;
    private readonly CancellationTokenSource? _handleLostCts;
    private readonly CancellationTokenRegistration[] _registrations;
    private readonly string _compositeResourceId;
    private readonly long _lockId;
    private readonly long? _fencingToken;
    private int _isDisposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="CompositeDistributedLockHandle"/> class.
    /// </summary>
    /// <param name="canonicalResourceIds">The list of canonicalized resource identifiers.</param>
    /// <param name="handles">The acquired individual lock handles.</param>
    /// <exception cref="ArgumentNullException"><paramref name="canonicalResourceIds"/> or <paramref name="handles"/> is <see langword="null"/>.</exception>
    public CompositeDistributedLockHandle(
        IReadOnlyList<string> canonicalResourceIds,
        IReadOnlyList<IDistributedLockHandle> handles)
    {
        ArgumentNullException.ThrowIfNull(canonicalResourceIds);
        ArgumentNullException.ThrowIfNull(handles);

        _handles = handles;
        _compositeResourceId = BuildCanonicalCompositeId(canonicalResourceIds);
        _lockId = DistributedLockExtensions.ComputeDeterministicLockId(_compositeResourceId);

        var cancelableCount = 0;
        long? maxFencing = null;
        for (var i = 0; i < _handles.Count; i++)
        {
            var handle = _handles[i];
            if (handle.HandleLostToken.CanBeCanceled)
            {
                cancelableCount++;
            }

            if (handle.FencingToken.HasValue)
            {
                maxFencing = maxFencing.HasValue
                    ? Math.Max(maxFencing.Value, handle.FencingToken.Value)
                    : handle.FencingToken.Value;
            }
        }

        _fencingToken = maxFencing;

        if (cancelableCount == 0)
        {
            _handleLostCts = null;
            _registrations = [];
        }
        else
        {
            var lostCts = new CancellationTokenSource();
            var registrations = new CancellationTokenRegistration[cancelableCount];
            var regIndex = 0;
            for (var i = 0; i < _handles.Count; i++)
            {
                var childToken = _handles[i].HandleLostToken;
                if (childToken.CanBeCanceled)
                {
                    registrations[regIndex++] = childToken.UnsafeRegister(CancelCompositeAction, lostCts);
                }
            }

            _handleLostCts = lostCts;
            _registrations = registrations;
        }
    }

    /// <inheritdoc />
    public string ResourceId => _compositeResourceId;

    /// <inheritdoc />
    public long LockId => _lockId;

    /// <inheritdoc />
    public CancellationToken HandleLostToken => _handleLostCts?.Token ?? CancellationToken.None;

    /// <inheritdoc />
    public long? FencingToken => _fencingToken;

    /// <summary>
    /// Asynchronously releases all child distributed lock handles and associated token registrations in reverse acquisition order.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; subsequent calls complete immediately.
    /// Exceptions thrown while releasing individual child handles are suppressed so remaining locks are still released.
    /// </remarks>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) composite lock release operation.</returns>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
        {
            return;
        }

        for (var i = 0; i < _registrations.Length; i++)
        {
            await _registrations[i].DisposeAsync().ConfigureAwait(false);
        }

        for (var i = _handles.Count - 1; i >= 0; i--)
        {
            var childHandle = _handles[i];
            try
            {
                await childHandle.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Suppress secondary exceptions during unwind so all locks release cleanly.
            }
        }
    }

    private static string BuildCanonicalCompositeId(IReadOnlyList<string> canonicalResourceIds)
    {
        if (canonicalResourceIds.Count == 0)
        {
            return string.Empty;
        }

        var builder = new StringBuilder();
        for (var i = 0; i < canonicalResourceIds.Count; i++)
        {
            if (i > 0)
            {
                builder.Append('+');
            }

            var segment = canonicalResourceIds[i];
            for (var c = 0; c < segment.Length; c++)
            {
                var ch = segment[c];
                if (ch is '\\' or '+')
                {
                    builder.Append('\\');
                }

                builder.Append(ch);
            }
        }

        return builder.ToString();
    }
}
