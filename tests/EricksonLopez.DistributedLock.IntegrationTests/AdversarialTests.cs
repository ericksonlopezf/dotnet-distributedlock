// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Data;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Sqlite;
using FluentAssertions;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

[Trait("Category", "Adversarial")]
public sealed class AdversarialTests : IDisposable
{
    private readonly string _dbPath;
    private readonly string _connectionString;

    public AdversarialTests()
    {
        _dbPath = Path.Combine(Path.GetTempPath(), $"adversarial_{Guid.NewGuid():N}.db");
        _connectionString = $"Data Source={_dbPath};Cache=Shared;Mode=ReadWriteCreate;";

        // Initialize WAL mode for maximal concurrency
        using var conn = new SqliteConnection(_connectionString);
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;";
        cmd.ExecuteNonQuery();
    }

    public void Dispose()
    {
        try
        {
            if (File.Exists(_dbPath))
            {
                File.Delete(_dbPath);
            }
        }
        catch
        {
            // Ignore temp file cleanup exceptions
        }
    }

    private SqliteDistributedLockProvider CreateProvider(SqliteLockOptions? options = null)
    {
        return new SqliteDistributedLockProvider(
            () => new SqliteConnection(_connectionString),
            NullLogger<SqliteDistributedLockProvider>.Instance,
            options ?? new SqliteLockOptions { CommandTimeoutSeconds = 15 });
    }

    [Fact]
    public async Task AdversarialAcquire_ThenAcquireSameResource_ReturnsConflict()
    {
        var provider1 = CreateProvider();
        var provider2 = CreateProvider();
        const string resource = "adv:single-lock";

        var lock1 = await provider1.TryAcquireAsync(resource);
        lock1.IsSuccess.Should().BeTrue("First acquisition must succeed");

        var lock2 = await provider2.TryAcquireAsync(resource);
        lock2.IsFailure.Should().BeTrue("Second immediate acquisition must fail");
        lock2.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);

        await lock1.Value.DisposeAsync();

        var lock2Retry = await provider2.TryAcquireAsync(resource);
        lock2Retry.IsSuccess.Should().BeTrue("Reacquisition after release must succeed");
        await lock2Retry.Value.DisposeAsync();
    }

    [Fact]
    public async Task AdversarialDouble_ReleaseIsIdempotentAnd_Safe()
    {
        var provider = CreateProvider();
        const string resource = "adv:double-release";

        var lockResult = await provider.TryAcquireAsync(resource);
        lockResult.IsSuccess.Should().BeTrue();

        var handle = lockResult.Value;

        // Concurrent multi-release with deterministic barrier synchronization
        const int releaserCount = 10;
        var barrier = new AsyncBarrier(releaserCount);
        var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var releaseTasks = Enumerable.Range(0, releaserCount).Select(_ => Task.Run(async () =>
        {
            await barrier.SignalAndWaitAsync().ConfigureAwait(false);
            await startGate.Task.ConfigureAwait(false);
            await handle.DisposeAsync();
        })).ToArray();

        await barrier.Task.ConfigureAwait(false);
        startGate.TrySetResult();
        Func<Task> act = async () => await Task.WhenAll(releaseTasks);

        await act.Should().NotThrowAsync("Multiple concurrent releases must be idempotent");

        // Verify resource can be reacquired immediately
        var reacquire = await provider.TryAcquireAsync(resource);
        reacquire.IsSuccess.Should().BeTrue();
        await reacquire.Value.DisposeAsync();
    }

    [Fact]
    public async Task AdversarialConcurrent_ReleaseAndAcquirePreservesMutual_Exclusion()
    {
        var provider = CreateProvider();
        const string resource = "adv:release-acquire-race";
        var detector = new MutualExclusionDetector();

        for (int iteration = 0; iteration < 20; iteration++)
        {
            var lock1 = await provider.TryAcquireAsync(resource);
            lock1.IsSuccess.Should().BeTrue();

            var barrier = new AsyncBarrier(2);
            var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var releaseTask = Task.Run(async () =>
            {
                await barrier.SignalAndWaitAsync().ConfigureAwait(false);
                await startGate.Task.ConfigureAwait(false);
                await lock1.Value.DisposeAsync();
            });

            var acquireTask = Task.Run(async () =>
            {
                await barrier.SignalAndWaitAsync().ConfigureAwait(false);
                await startGate.Task.ConfigureAwait(false);
                return await provider.TryAcquireAsync(resource, TimeSpan.FromMilliseconds(500));
            });

            await barrier.Task.ConfigureAwait(false);
            startGate.TrySetResult();
            await releaseTask;
            var acquireResult = await acquireTask;

            acquireResult.IsSuccess.Should().BeTrue("Contender must acquire once released without race corruption");
            await detector.ExecuteCriticalSectionAsync(async () =>
            {
                await Task.Yield();
            });
            await acquireResult.Value.DisposeAsync();
        }

        detector.AssertMutualExclusion();
    }

    [Fact]
    public async Task AdversarialCancel_DuringAcquiringDoesNotLeaveOrphaned_Lock()
    {
        var provider = CreateProvider();
        const string resource = "adv:cancel-in-flight-acquiring";

        // Step 1: Hold the lock with first owner so second contender must wait/poll in-flight
        var holder = await provider.TryAcquireAsync(resource);
        holder.IsSuccess.Should().BeTrue("Initial lock acquisition must succeed");

        // Step 2: Second contender attempts acquisition with active in-flight cancellation
        using var cts = new CancellationTokenSource();
        var acquireStartedSignal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var acquireTask = Task.Run(async () =>
        {
            acquireStartedSignal.TrySetResult();
            return await provider.TryAcquireAsync(resource, TimeSpan.FromSeconds(5), cts.Token);
        });

        // Wait until acquire has actually started running
        await acquireStartedSignal.Task.ConfigureAwait(false);
        // Give window to ensure contender entered active polling loop, then trigger in-flight cancellation
        await Task.Delay(50);
        cts.Cancel();

        var result = await acquireTask;
        result.IsFailure.Should().BeTrue("In-flight acquisition must abort when canceled");
        result.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);

        // Step 3: First owner releases lock cleanly
        await holder.Value.DisposeAsync();

        // Step 4: Subsequent acquisition must succeed immediately - no zombie or orphaned lock
        var subsequentAcquisition = await provider.TryAcquireAsync(resource);
        subsequentAcquisition.IsSuccess.Should().BeTrue("No orphaned or zombie lock should exist after in-flight canceled acquisition");
        await subsequentAcquisition.Value.DisposeAsync();
    }

    [Fact]
    public async Task AdversarialCancel_DuringPollingAborts_Promptly()
    {
        var provider = CreateProvider();
        const string resource = "adv:cancel-polling";

        var heldLock = await provider.TryAcquireAsync(resource);
        heldLock.IsSuccess.Should().BeTrue();

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));

        var sw = System.Diagnostics.Stopwatch.StartNew();
        var timeoutResult = await provider.TryAcquireAsync(resource, TimeSpan.FromSeconds(10), cts.Token);
        sw.Stop();

        timeoutResult.IsFailure.Should().BeTrue();
        timeoutResult.Error.Code.Should().Be(DistributedLockErrors.Canceled.Code);
        sw.ElapsedMilliseconds.Should().BeLessThan(2000, "Must abort well before the 10s timeout when canceled");

        await heldLock.Value.DisposeAsync();
    }

    [Fact]
    public async Task AdversarialHigh_ContentionThrashing50TasksNoDouble_Ownership()
    {
        var provider = CreateProvider(new SqliteLockOptions
        {
            CommandTimeoutSeconds = 15,
            RetryInterval = TimeSpan.FromMilliseconds(5),
            BackoffJitter = true
        });

        const string resource = "adv:thrashing-resource";
        var detector = new MutualExclusionDetector();
        const int contenders = 50;

        var barrier = new AsyncBarrier(contenders);
        var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var tasks = Enumerable.Range(0, contenders).Select(_ => Task.Run(async () =>
        {
            await barrier.SignalAndWaitAsync().ConfigureAwait(false);
            await startGate.Task.ConfigureAwait(false);

            // Attempt acquisition with up to 2 seconds wait
            var lockResult = await provider.TryAcquireAsync(resource, TimeSpan.FromSeconds(2));
            if (lockResult.IsSuccess)
            {
                await using (lockResult.Value)
                {
                    await detector.ExecuteCriticalSectionAsync(async () =>
                    {
                        // Simulate critical section
                        await Task.Delay(5);
                    });
                }
            }
        })).ToArray();

        // Deterministic zero-jitter start gate release
        await barrier.Task.ConfigureAwait(false);
        startGate.TrySetResult();

        await Task.WhenAll(tasks);

        detector.AssertMutualExclusion();
        detector.TotalEntered.Should().BeGreaterThan(0, "At least one contender should have succeeded");
    }

    [Fact]
    public async Task AdversarialExecuteWithLockAsync_ReleasesOn_Exception()
    {
        var provider = CreateProvider();
        const string resource = "adv:scope-exception";

        Func<Task> act = async () =>
        {
            await provider.ExecuteWithLockAsync(resource, _ => throw new InvalidOperationException("Simulated domain crash"));
        };

        await act.Should().ThrowAsync<InvalidOperationException>();

        // Lock must have been cleanly released despite unhandled exception in action
        var reacquire = await provider.TryAcquireAsync(resource);
        reacquire.IsSuccess.Should().BeTrue("Lock handle must be released when action throws");
        await reacquire.Value.DisposeAsync();
    }

    [Fact]
    public async Task AdversarialConnection_SeveranceDetectsLossAndCancels_HandleLostToken()
    {
        // Provider with short 100ms keepalive
        await using var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync();

        var provider = new SqliteDistributedLockProvider(
            () => connection,
            NullLogger<SqliteDistributedLockProvider>.Instance,
            new SqliteLockOptions
            {
                KeepaliveCadence = TimeSpan.FromMilliseconds(100)
            });

        const string resource = "adv:socket-severance";

        var handleResult = await provider.TryAcquireHandleAsync(resource);
        handleResult.IsSuccess.Should().BeTrue();
        var handle = handleResult.Value;

        // Simulate sudden TCP socket drop / connection close
        await connection.CloseAsync();

        // Wait for keepalive loop to detect closed connection
        using var waitCts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        while (!handle.HandleLostToken.IsCancellationRequested && !waitCts.IsCancellationRequested)
        {
            await Task.Delay(50);
        }

        handle.HandleLostToken.IsCancellationRequested.Should().BeTrue(
            "HandleLostToken MUST be canceled when underlying connection drops!");

        await handle.DisposeAsync();
    }

    public sealed class MutualExclusionDetector
    {
        private int _currentOwners;
        private int _peakSimultaneousOwners;
        private int _totalCriticalSectionsEntered;

        public async Task<T> ExecuteCriticalSectionAsync<T>(Func<Task<T>> criticalAction)
        {
            int current = Interlocked.Increment(ref _currentOwners);
            UpdatePeak(current);

            try
            {
                return await criticalAction();
            }
            finally
            {
                Interlocked.Decrement(ref _currentOwners);
                Interlocked.Increment(ref _totalCriticalSectionsEntered);
            }
        }

        public async Task ExecuteCriticalSectionAsync(Func<Task> criticalAction)
        {
            int current = Interlocked.Increment(ref _currentOwners);
            UpdatePeak(current);

            try
            {
                await criticalAction();
            }
            finally
            {
                Interlocked.Decrement(ref _currentOwners);
                Interlocked.Increment(ref _totalCriticalSectionsEntered);
            }
        }

        private void UpdatePeak(int current)
        {
            int prev;
            do
            {
                prev = Volatile.Read(ref _peakSimultaneousOwners);
                if (current <= prev) break;
            } while (Interlocked.CompareExchange(ref _peakSimultaneousOwners, current, prev) != prev);
        }

        public int PeakOwners => Volatile.Read(ref _peakSimultaneousOwners);
        public int TotalEntered => Volatile.Read(ref _totalCriticalSectionsEntered);

        public void AssertMutualExclusion()
        {
            PeakOwners.Should().BeInRange(0, 1,
                "MUTUAL EXCLUSION VIOLATION: Observed {0} simultaneous owners in critical section!", PeakOwners);
        }
    }

    private sealed class AsyncBarrier(int participantCount)
    {
        private int _remaining = participantCount;
        private readonly TaskCompletionSource _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task SignalAndWaitAsync()
        {
            if (Interlocked.Decrement(ref _remaining) == 0)
            {
                _tcs.TrySetResult();
            }
            return _tcs.Task;
        }

        public Task Task => _tcs.Task;
    }
}
