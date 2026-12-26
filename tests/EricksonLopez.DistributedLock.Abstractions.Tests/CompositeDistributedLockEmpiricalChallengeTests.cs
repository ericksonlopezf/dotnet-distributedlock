// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using FluentAssertions;
using Xunit;

namespace EricksonLopez.DistributedLock.Abstractions.Tests;

[Trait("Category", "EmpiricalChallenge")]
public sealed class CompositeDistributedLockEmpiricalChallengeTests
{
    private sealed class TrackingLockHandle : IDistributedLockHandle
    {
        private readonly ConcurrentQueue<string> _events;
        private readonly CancellationTokenSource _cts = new();

        public TrackingLockHandle(string resourceId, ConcurrentQueue<string> events, long? fencingToken = null)
        {
            ResourceId = resourceId;
            _events = events;
            FencingToken = fencingToken;
            LockId = resourceId.GetHashCode();
        }

        public string ResourceId { get; }
        public long LockId { get; }
        public CancellationToken HandleLostToken => _cts.Token;
        public long? FencingToken { get; }
        public int DisposeCount { get; private set; }

        public void SimulateLockLoss() => _cts.Cancel();

        public ValueTask DisposeAsync()
        {
            DisposeCount++;
            _events.Enqueue($"Dispose:{ResourceId}");
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ConfigurableMockProvider : IDistributedLockProvider
    {
        private readonly ConcurrentQueue<string> _events;
        private readonly HashSet<string> _failResources;
        private readonly HashSet<string> _throwResources;
        private readonly Dictionary<string, long?> _fencingTokens;
        private readonly ConcurrentDictionary<string, TrackingLockHandle> _createdHandles = new();

        public ConfigurableMockProvider(
            ConcurrentQueue<string> events,
            IEnumerable<string>? failResources = null,
            IEnumerable<string>? throwResources = null,
            Dictionary<string, long?>? fencingTokens = null)
        {
            _events = events;
            _failResources = new HashSet<string>(failResources ?? Enumerable.Empty<string>());
            _throwResources = new HashSet<string>(throwResources ?? Enumerable.Empty<string>());
            _fencingTokens = fencingTokens ?? new Dictionary<string, long?>();
        }

        public ConcurrentDictionary<string, TrackingLockHandle> CreatedHandles => _createdHandles;

        public Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
            string resourceId,
            CancellationToken cancellationToken = default)
        {
            return AcquireHandleAsync(resourceId, Timeout.InfiniteTimeSpan, cancellationToken);
        }

        public Task<Result<IDistributedLockHandle>> AcquireHandleAsync(
            string resourceId,
            TimeSpan timeout,
            CancellationToken cancellationToken = default)
        {
            _events.Enqueue($"Acquire:{resourceId}");

            if (_throwResources.Contains(resourceId))
            {
                throw new InvalidOperationException($"Simulated fault for {resourceId}");
            }

            if (_failResources.Contains(resourceId))
            {
                return Task.FromResult(Result<IDistributedLockHandle>.Failure(DistributedLockErrors.LockAlreadyHeld));
            }

            _fencingTokens.TryGetValue(resourceId, out var fencing);
            var handle = new TrackingLockHandle(resourceId, _events, fencing);
            _createdHandles[resourceId] = handle;
            return Task.FromResult(Result<IDistributedLockHandle>.Success(handle));
        }

        public Task<Result<IAsyncDisposable>> TryAcquireAsync(string resourceId, CancellationToken cancellationToken = default)
            => throw new NotImplementedException();

        public Task<Result<IAsyncDisposable>> TryAcquireAsync(string resourceId, TimeSpan timeout, CancellationToken cancellationToken = default)
            => throw new NotImplementedException();

        public Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(string resourceId, CancellationToken cancellationToken = default)
            => AcquireHandleAsync(resourceId, cancellationToken);

        public Task<Result<IDistributedLockHandle>> TryAcquireHandleAsync(string resourceId, TimeSpan timeout, CancellationToken cancellationToken = default)
            => AcquireHandleAsync(resourceId, timeout, cancellationToken);
    }

    [Fact]
    public async Task AcquireAllAsync_NullOrEmptyArguments_ThrowExpectedExceptions()
    {
        IDistributedLockProvider nullProvider = null!;
        var provider = new ConfigurableMockProvider(new ConcurrentQueue<string>());

        var actNullProvider = () => nullProvider.AcquireAllAsync(new[] { "res1" });
        await actNullProvider.Should().ThrowAsync<ArgumentNullException>();

        var actNullResources = () => provider.AcquireAllAsync(null!);
        await actNullResources.Should().ThrowAsync<ArgumentNullException>();

        var actEmptyResources = () => provider.AcquireAllAsync(Array.Empty<string>());
        await actEmptyResources.Should().ThrowAsync<ArgumentException>();

        var actWhitespaceOnly = () => provider.AcquireAllAsync(new[] { "   ", "\t" });
        await actWhitespaceOnly.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task AcquireAllAsync_Deduplicates_AndCanonicalizesOrder()
    {
        var events = new ConcurrentQueue<string>();
        var provider = new ConfigurableMockProvider(events);

        // Input contains duplicates and unsorted resources
        var input = new[] { "res:delta", "res:alpha", "res:charlie", "res:alpha", "res:beta" };

        var result = await provider.AcquireAllAsync(input);

        result.IsSuccess.Should().BeTrue();
        result.Value.ResourceId.Should().Be("res:alpha+res:beta+res:charlie+res:delta");

        // Verify acquisition occurred in strict canonical ordinal order
        var eventList = events.ToList();
        eventList.Should().Equal(
            "Acquire:res:alpha",
            "Acquire:res:beta",
            "Acquire:res:charlie",
            "Acquire:res:delta");

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task AcquireAllAsync_WhenCollectionContainsNullOrWhitespaceElement_ThrowsArgumentException()
    {
        var provider = new ConfigurableMockProvider(new ConcurrentQueue<string>());

        var actWhitespace = () => provider.AcquireAllAsync(new[] { "res:alpha", "  ", "res:beta" });
        await actWhitespace.Should().ThrowAsync<ArgumentException>().WithParameterName("resourceIds");

        var actNull = () => provider.AcquireAllAsync(new string?[] { "res:alpha", null }!);
        await actNull.Should().ThrowAsync<ArgumentException>().WithParameterName("resourceIds");
    }

    [Fact]
    public async Task AcquireAllAsync_StrictLIFORollback_WhenSubsequentAcquisitionFails()
    {
        var events = new ConcurrentQueue<string>();
        // Fail on the 4th resource
        var provider = new ConfigurableMockProvider(events, failResources: new[] { "res:delta" });

        var input = new[] { "res:delta", "res:beta", "res:alpha", "res:charlie" };

        var result = await provider.AcquireAllAsync(input);

        result.IsFailure.Should().BeTrue();
        result.Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);

        var eventList = events.ToList();
        // Acquisition in canonical order: alpha, beta, charlie, then delta fails
        // Rollback MUST happen in reverse LIFO order: charlie, then beta, then alpha!
        eventList.Should().Equal(
            "Acquire:res:alpha",
            "Acquire:res:beta",
            "Acquire:res:charlie",
            "Acquire:res:delta",
            "Dispose:res:charlie",
            "Dispose:res:beta",
            "Dispose:res:alpha");

        // Verify all acquired handles were disposed exactly once
        provider.CreatedHandles["res:alpha"].DisposeCount.Should().Be(1);
        provider.CreatedHandles["res:beta"].DisposeCount.Should().Be(1);
        provider.CreatedHandles["res:charlie"].DisposeCount.Should().Be(1);
        provider.CreatedHandles.ContainsKey("res:delta").Should().BeFalse();
    }

    [Fact]
    public async Task AcquireAllAsync_StrictLIFORollback_WhenAcquisitionThrowsException()
    {
        var events = new ConcurrentQueue<string>();
        // Throw on the 3rd resource
        var provider = new ConfigurableMockProvider(events, throwResources: new[] { "res:charlie" });

        var input = new[] { "res:charlie", "res:alpha", "res:beta" };

        var act = () => provider.AcquireAllAsync(input);

        await act.Should().ThrowAsync<InvalidOperationException>()
            .WithMessage("Simulated fault for res:charlie");

        var eventList = events.ToList();
        // Acquisition: alpha, beta, then charlie throws
        // Rollback MUST dispose beta FIRST, then alpha SECOND!
        eventList.Should().Equal(
            "Acquire:res:alpha",
            "Acquire:res:beta",
            "Acquire:res:charlie",
            "Dispose:res:beta",
            "Dispose:res:alpha");

        provider.CreatedHandles["res:alpha"].DisposeCount.Should().Be(1);
        provider.CreatedHandles["res:beta"].DisposeCount.Should().Be(1);
    }

    [Fact]
    public async Task CompositeDistributedLockHandle_FencingToken_AggregatesMaxToken()
    {
        var events = new ConcurrentQueue<string>();
        var tokens = new Dictionary<string, long?>
        {
            ["res:1"] = 100L,
            ["res:2"] = 500L,
            ["res:3"] = 250L
        };
        var provider = new ConfigurableMockProvider(events, fencingTokens: tokens);

        var result = await provider.AcquireAllAsync(new[] { "res:1", "res:2", "res:3" });

        result.IsSuccess.Should().BeTrue();
        result.Value.FencingToken.Should().Be(500L, "Composite fencing token should be the maximum of individual handles");

        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task CompositeDistributedLockHandle_HandleLostToken_SignalsWhenAnyUnderlyingTokenSignals()
    {
        var events = new ConcurrentQueue<string>();
        var provider = new ConfigurableMockProvider(events);

        var result = await provider.AcquireAllAsync(new[] { "res:a", "res:b", "res:c" });
        result.IsSuccess.Should().BeTrue();
        var composite = result.Value;

        composite.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        // Simulate lock loss on res:b
        provider.CreatedHandles["res:b"].SimulateLockLoss();

        composite.HandleLostToken.IsCancellationRequested.Should().BeTrue(
            "Composite HandleLostToken MUST signal when any constituent handle loses its lock");

        await composite.DisposeAsync();
    }

    [Fact]
    public async Task CompositeDistributedLockHandle_DisposeAsyncUnwindsInStrictLIFOOrder_AndIsIdempotent()
    {
        var events = new ConcurrentQueue<string>();
        var provider = new ConfigurableMockProvider(events);

        var result = await provider.AcquireAllAsync(new[] { "res:1", "res:2", "res:3" });
        result.IsSuccess.Should().BeTrue();
        var composite = result.Value;

        // Clear acquisition events so we only see dispose events
        events.Clear();

        await composite.DisposeAsync();

        var eventList = events.ToList();
        // Disposal MUST be reverse LIFO: res:3, then res:2, then res:1
        eventList.Should().Equal(
            "Dispose:res:3",
            "Dispose:res:2",
            "Dispose:res:1");

        // Second disposal must be a no-op
        await composite.DisposeAsync();

        events.Count.Should().Be(3, "Second DisposeAsync call must be strictly idempotent");
    }

    [Fact]
    public async Task CompositeDistributedLockHandle_CheckWaitHandleBehavior_AfterDisposeAsync()
    {
        var events = new ConcurrentQueue<string>();
        var provider = new ConfigurableMockProvider(events);

        var result = await provider.AcquireAllAsync(new[] { "res:x", "res:y" });
        result.IsSuccess.Should().BeTrue();
        var composite = result.Value;
        var token = composite.HandleLostToken;

        await composite.DisposeAsync();

        // Verification: Accessing WaitHandle does NOT throw ObjectDisposedException
        Action act = () => { var _ = token.WaitHandle; };
        act.Should().NotThrow("HandleLostToken must remain safe to observe after clean DisposeAsync");
        token.WaitHandle.Should().NotBeNull();
        token.IsCancellationRequested.Should().BeFalse("HandleLostToken should not signal cancellation on clean handle release");
    }

    [Fact]
    public async Task CompositeDistributedLockHandle_Under100ConcurrentTasksWaitHandleAndCallbacks_NeverThrowObjectDisposedException()
    {
        const int taskCount = 100;
        var exceptions = new ConcurrentBag<Exception>();

        var tasks = Enumerable.Range(0, taskCount).Select(async i =>
        {
            try
            {
                var events = new ConcurrentQueue<string>();
                var provider = new ConfigurableMockProvider(events);
                var result = await provider.AcquireAllAsync(new[] { $"res:{i}:a", $"res:{i}:b" });
                result.IsSuccess.Should().BeTrue();

                var composite = result.Value;
                var token = composite.HandleLostToken;

                var callbackCount = 0;
                using var regBefore = token.Register(() => Interlocked.Increment(ref callbackCount));
                var whBefore = token.WaitHandle;
                whBefore.Should().NotBeNull();
                token.IsCancellationRequested.Should().BeFalse();

                var disposeTask = Task.Run(async () =>
                {
                    await composite.DisposeAsync();
                });

                var whDuring = token.WaitHandle;
                whDuring.Should().NotBeNull();
                using var regDuring = token.Register(() => Interlocked.Increment(ref callbackCount));

                await disposeTask;

                var whAfter = token.WaitHandle;
                whAfter.Should().NotBeNull();
                token.IsCancellationRequested.Should().BeFalse("Clean disposal must NEVER cancel HandleLostToken");

                using var regAfter = token.Register(() => Interlocked.Increment(ref callbackCount));
                callbackCount.Should().Be(0, "No callbacks should have been invoked on clean disposal");
            }
            catch (Exception ex)
            {
                exceptions.Add(ex);
            }
        });

        await Task.WhenAll(tasks);
        exceptions.Should().BeEmpty("Zero ObjectDisposedException or other exceptions under 100 concurrent tasks");
    }

    [Fact]
    public async Task CompositeDistributedLockHandle_InvoluntaryLossUnderStress_CancelsTokenAndTriggersCallbacks()
    {
        const int taskCount = 100;
        var exceptions = new ConcurrentBag<Exception>();

        var tasks = Enumerable.Range(0, taskCount).Select(async i =>
        {
            try
            {
                var events = new ConcurrentQueue<string>();
                var provider = new ConfigurableMockProvider(events);
                var result = await provider.AcquireAllAsync(new[] { $"res:loss:{i}:1", $"res:loss:{i}:2" });
                result.IsSuccess.Should().BeTrue();

                var composite = result.Value;
                var token = composite.HandleLostToken;

                int callbackFired = 0;
                using var reg = token.Register(() => Interlocked.Increment(ref callbackFired));

                provider.CreatedHandles[$"res:loss:{i}:2"].SimulateLockLoss();

                token.IsCancellationRequested.Should().BeTrue();
                callbackFired.Should().Be(1);

                token.WaitHandle.WaitOne(0).Should().BeTrue();

                await composite.DisposeAsync();
            }
            catch (Exception ex)
            {
                exceptions.Add(ex);
            }
        });

        await Task.WhenAll(tasks);
        exceptions.Should().BeEmpty();
    }
}

