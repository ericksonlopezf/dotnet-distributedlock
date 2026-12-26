// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;

namespace EricksonLopez.DistributedLock.Abstractions;

/// <summary>
/// Provides OpenTelemetry instrumentation and metrics for distributed lock operations.
/// </summary>
/// <remarks>
/// By default (<see cref="IncludeHighCardinalityTags"/> is <see langword="false"/>), all metric instruments
/// emit strictly bounded low-cardinality dimensions (<c>provider</c>, <c>lock_type</c>, <c>status</c>) to
/// prevent OpenTelemetry / Prometheus time-series memory exhaustion and avoid leaking dynamic business
/// identifiers into telemetry aggregators. Set <see cref="IncludeHighCardinalityTags"/> to <see langword="true"/>
/// only in controlled diagnostic environments where raw <c>resource_id</c> and <c>lock_id</c> tags are required.
/// </remarks>
public static class DistributedLockMetrics
{
    /// <summary>
    /// Gets the name of the OpenTelemetry meter for distributed lock telemetry.
    /// </summary>
    public const string MeterName = "EricksonLopez.DistributedLock";

    /// <summary>
    /// Gets the version of the OpenTelemetry meter for distributed lock telemetry.
    /// </summary>
    public const string MeterVersion = "1.0.0";

    /// <summary>Specifies the canonical lock scope tag value for dedicated session locks.</summary>
    public const string LockTypeSession = "session";

    /// <summary>Specifies the canonical lock scope tag value for caller-supplied ambient connection locks.</summary>
    public const string LockTypeAmbient = "ambient";

    /// <summary>Specifies the canonical lock scope tag value for transaction-bound locks.</summary>
    public const string LockTypeTransaction = "transaction";

    /// <summary>Specifies the canonical status tag value for successful lock acquisitions.</summary>
    public const string StatusAcquired = "acquired";

    /// <summary>Specifies the canonical status tag value for immediate non-blocking contention.</summary>
    public const string StatusAlreadyHeld = "already_held";

    /// <summary>Specifies the canonical status tag value for bounded wait timeout expiration.</summary>
    public const string StatusTimeout = "timeout";

    /// <summary>Specifies the canonical status tag value for canceled acquisition attempts.</summary>
    public const string StatusCanceled = "canceled";

    /// <summary>Specifies the canonical status tag value for unexpected infrastructure errors.</summary>
    public const string StatusError = "error";

    /// <summary>Specifies the canonical status tag value for database deadlock victim aborts.</summary>
    public const string StatusDeadlockVictim = "deadlock_victim";

    private const string UnspecifiedProvider = "unspecified";
    private const string TagProvider = "provider";
    private const string TagResourceId = "resource_id";
    private const string TagLockType = "lock_type";
    private const string TagStatus = "status";
    private const string TagLockId = "lock_id";
    private const string UnitAcquisition = "{acquisition}";
    private const string UnitMilliseconds = "ms";
    private const string UnitLock = "{lock}";
    private const string DescAcquisitions = "Number of distributed lock acquisition attempts categorized by outcome.";
    private const string DescHoldDuration = "Duration in milliseconds for which an acquired distributed lock was held.";
    private const string DescWaitDuration = "Duration in milliseconds spent attempting to acquire the distributed lock.";
    private const string DescLockLost = "Number of held distributed locks lost unexpectedly due to socket or session severance.";

    private static readonly Meter Meter = new(MeterName, MeterVersion);

    private static readonly Counter<long> AcquisitionsCounter = Meter.CreateCounter<long>(
        name: "distributed_lock.acquisitions",
        unit: UnitAcquisition,
        description: DescAcquisitions);

    private static readonly Histogram<double> HoldDurationHistogram = Meter.CreateHistogram<double>(
        name: "distributed_lock.hold_duration",
        unit: UnitMilliseconds,
        description: DescHoldDuration);

    private static readonly Histogram<double> WaitDurationHistogram = Meter.CreateHistogram<double>(
        name: "distributed_lock.wait_duration",
        unit: UnitMilliseconds,
        description: DescWaitDuration);

    private static readonly Counter<long> LockLostCounter = Meter.CreateCounter<long>(
        name: "distributed_lock.lost",
        unit: UnitLock,
        description: DescLockLost);

    /// <summary>
    /// Gets or sets a value indicating whether high-cardinality <c>resource_id</c> and <c>lock_id</c> tags
    /// are attached to emitted metric measurements. Defaults to <see langword="false"/>.
    /// </summary>
    public static bool IncludeHighCardinalityTags { get; set; }

    /// <summary>
    /// Records a distributed lock acquisition attempt and its outcome.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource for which the lock was attempted.</param>
    /// <param name="lockType">The type of lock attempted. Canonical values include "session", "ambient", or "transaction".</param>
    /// <param name="status">The outcome status of the acquisition attempt.</param>
    public static void RecordAcquisition(string resourceId, string lockType, string status)
    {
        RecordAcquisition(resourceId, lockType, status, UnspecifiedProvider);
    }

    /// <summary>
    /// Records a distributed lock acquisition attempt and its outcome for a specific storage provider.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource for which the lock was attempted.</param>
    /// <param name="lockType">The type of lock attempted. Canonical values include "session", "ambient", or "transaction".</param>
    /// <param name="status">The outcome status of the acquisition attempt.</param>
    /// <param name="provider">The low-cardinality storage provider identifier (for example, "postgresql" or "redis").</param>
    public static void RecordAcquisition(string resourceId, string lockType, string status, string provider)
    {
        if (AcquisitionsCounter.Enabled)
        {
            var normalizedProvider = string.IsNullOrWhiteSpace(provider) ? UnspecifiedProvider : provider;

            if (IncludeHighCardinalityTags)
            {
                ReadOnlySpan<KeyValuePair<string, object?>> tags =
                [
                    new KeyValuePair<string, object?>(TagProvider, normalizedProvider),
                    new KeyValuePair<string, object?>(TagResourceId, resourceId),
                    new KeyValuePair<string, object?>(TagLockType, lockType),
                    new KeyValuePair<string, object?>(TagStatus, status),
                ];
                AcquisitionsCounter.Add(1, tags);
            }
            else
            {
                AcquisitionsCounter.Add(
                    1,
                    new KeyValuePair<string, object?>(TagProvider, normalizedProvider),
                    new KeyValuePair<string, object?>(TagLockType, lockType),
                    new KeyValuePair<string, object?>(TagStatus, status));
            }
        }
    }

    /// <summary>
    /// Records the duration spent waiting to acquire a distributed lock.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource for which the lock was attempted.</param>
    /// <param name="lockType">The type of lock attempted. Canonical values include "session", "ambient", or "transaction".</param>
    /// <param name="status">The outcome status of the acquisition attempt.</param>
    /// <param name="durationMs">The elapsed duration in milliseconds spent waiting.</param>
    public static void RecordWaitDuration(string resourceId, string lockType, string status, double durationMs)
    {
        RecordWaitDuration(resourceId, lockType, status, durationMs, UnspecifiedProvider);
    }

    /// <summary>
    /// Records the duration spent waiting to acquire a distributed lock for a specific storage provider.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource for which the lock was attempted.</param>
    /// <param name="lockType">The type of lock attempted. Canonical values include "session", "ambient", or "transaction".</param>
    /// <param name="status">The outcome status of the acquisition attempt.</param>
    /// <param name="durationMs">The elapsed duration in milliseconds spent waiting.</param>
    /// <param name="provider">The low-cardinality storage provider identifier (for example, "postgresql" or "redis").</param>
    public static void RecordWaitDuration(string resourceId, string lockType, string status, double durationMs, string provider)
    {
        if (WaitDurationHistogram.Enabled)
        {
            var normalizedProvider = string.IsNullOrWhiteSpace(provider) ? UnspecifiedProvider : provider;

            if (IncludeHighCardinalityTags)
            {
                ReadOnlySpan<KeyValuePair<string, object?>> tags =
                [
                    new KeyValuePair<string, object?>(TagProvider, normalizedProvider),
                    new KeyValuePair<string, object?>(TagResourceId, resourceId),
                    new KeyValuePair<string, object?>(TagLockType, lockType),
                    new KeyValuePair<string, object?>(TagStatus, status),
                ];
                WaitDurationHistogram.Record(durationMs, tags);
            }
            else
            {
                WaitDurationHistogram.Record(
                    durationMs,
                    new KeyValuePair<string, object?>(TagProvider, normalizedProvider),
                    new KeyValuePair<string, object?>(TagLockType, lockType),
                    new KeyValuePair<string, object?>(TagStatus, status));
            }
        }
    }

    /// <summary>
    /// Records the duration for which an acquired distributed lock was held prior to disposal.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource whose lock was held.</param>
    /// <param name="lockType">The type of lock held. Canonical values include "session", "ambient", or "transaction".</param>
    /// <param name="durationMs">The duration in milliseconds the lock was held.</param>
    public static void RecordHoldDuration(string resourceId, string lockType, double durationMs)
    {
        RecordHoldDuration(resourceId, lockType, durationMs, UnspecifiedProvider);
    }

    /// <summary>
    /// Records the duration for which an acquired distributed lock was held prior to disposal for a specific storage provider.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource whose lock was held.</param>
    /// <param name="lockType">The type of lock held. Canonical values include "session", "ambient", or "transaction".</param>
    /// <param name="durationMs">The duration in milliseconds the lock was held.</param>
    /// <param name="provider">The low-cardinality storage provider identifier (for example, "postgresql" or "redis").</param>
    public static void RecordHoldDuration(string resourceId, string lockType, double durationMs, string provider)
    {
        if (HoldDurationHistogram.Enabled)
        {
            var normalizedProvider = string.IsNullOrWhiteSpace(provider) ? UnspecifiedProvider : provider;

            if (IncludeHighCardinalityTags)
            {
                HoldDurationHistogram.Record(
                    durationMs,
                    new KeyValuePair<string, object?>(TagProvider, normalizedProvider),
                    new KeyValuePair<string, object?>(TagResourceId, resourceId),
                    new KeyValuePair<string, object?>(TagLockType, lockType));
            }
            else
            {
                HoldDurationHistogram.Record(
                    durationMs,
                    new KeyValuePair<string, object?>(TagProvider, normalizedProvider),
                    new KeyValuePair<string, object?>(TagLockType, lockType));
            }
        }
    }

    /// <summary>
    /// Records an unexpected loss of distributed lock ownership.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource whose lock was lost.</param>
    /// <param name="lockId">The 64-bit numerical identifier of the lost lock.</param>
    public static void RecordLockLost(string resourceId, long lockId)
    {
        RecordLockLost(resourceId, lockId, UnspecifiedProvider);
    }

    /// <summary>
    /// Records an unexpected loss of distributed lock ownership for a specific storage provider.
    /// </summary>
    /// <param name="resourceId">The unique identifier of the resource whose lock was lost.</param>
    /// <param name="lockId">The 64-bit numerical identifier of the lost lock.</param>
    /// <param name="provider">The low-cardinality storage provider identifier (for example, "postgresql" or "redis").</param>
    public static void RecordLockLost(string resourceId, long lockId, string provider)
    {
        if (LockLostCounter.Enabled)
        {
            var normalizedProvider = string.IsNullOrWhiteSpace(provider) ? UnspecifiedProvider : provider;

            if (IncludeHighCardinalityTags)
            {
                LockLostCounter.Add(
                    1,
                    new KeyValuePair<string, object?>(TagProvider, normalizedProvider),
                    new KeyValuePair<string, object?>(TagResourceId, resourceId),
                    new KeyValuePair<string, object?>(TagLockId, lockId));
            }
            else
            {
                LockLostCounter.Add(
                    1,
                    new KeyValuePair<string, object?>(TagProvider, normalizedProvider));
            }
        }
    }
}
