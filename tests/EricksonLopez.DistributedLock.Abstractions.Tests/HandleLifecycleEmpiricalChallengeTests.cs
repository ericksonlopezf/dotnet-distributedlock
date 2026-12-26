// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using FluentAssertions;
using Xunit;

namespace EricksonLopez.DistributedLock.Abstractions.Tests;

[Trait("Category", "EmpiricalChallenge")]
public sealed class HandleLifecycleEmpiricalChallengeTests
{
    private sealed class MockLockHandle : IDistributedLockHandle
    {
        private readonly CancellationTokenSource _cts = new();
        private int _disposeCount;
        private readonly Func<ValueTask>? _onDispose;

        public MockLockHandle(string resourceId, long lockId = 1, long? fencingToken = null, Func<ValueTask>? onDispose = null)
        {
            ResourceId = resourceId;
            LockId = lockId;
            FencingToken = fencingToken;
            _onDispose = onDispose;
        }

        public string ResourceId { get; }
        public long LockId { get; }
        public CancellationToken HandleLostToken => _cts.Token;
        public long? FencingToken { get; }
        public int DisposeCount => Volatile.Read(ref _disposeCount);

        public void TriggerLockLoss() => _cts.Cancel();

        public async ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            if (_onDispose is not null)
            {
                await _onDispose().ConfigureAwait(false);
            }
        }
    }

    #region 1. CompositeDistributedLockHandle Lifecycle & State Invariants

    [Fact]
    public async Task CompositeHandle_CleanDisposal_PreservesHandleLostTokenStateAndWaitHandle()
    {
        var h1 = new MockLockHandle("res:1");
        var h2 = new MockLockHandle("res:2");
        var composite = new CompositeDistributedLockHandle(new[] { "res:1", "res:2" }, new[] { h1, h2 });

        var token = composite.HandleLostToken;
        token.IsCancellationRequested.Should().BeFalse();

        await composite.DisposeAsync();

        // INVARIANT: Clean disposal must NEVER trigger HandleLostToken
        token.IsCancellationRequested.Should().BeFalse("Clean disposal is voluntary release, not lock loss");

        // INVARIANT: WaitHandle must be accessible post-disposal without ObjectDisposedException
        var act = () => token.WaitHandle;
        act.Should().NotThrow<ObjectDisposedException>();
        token.WaitHandle.Should().NotBeNull();
        token.WaitHandle.WaitOne(0).Should().BeFalse();

        h1.DisposeCount.Should().Be(1);
        h2.DisposeCount.Should().Be(1);
    }

    [Fact]
    public async Task CompositeHandle_InvoluntaryLossOnAnyConstituent_CancelsCompositeToken()
    {
        var h1 = new MockLockHandle("res:1");
        var h2 = new MockLockHandle("res:2");
        var h3 = new MockLockHandle("res:3");
        var composite = new CompositeDistributedLockHandle(new[] { "res:1", "res:2", "res:3" }, new[] { h1, h2, h3 });

        composite.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        // Constituent 2 loses lock
        h2.TriggerLockLoss();

        composite.HandleLostToken.IsCancellationRequested.Should().BeTrue("Lock loss on any child must cancel the composite token");
        composite.HandleLostToken.WaitHandle.WaitOne(0).Should().BeTrue();

        await composite.DisposeAsync();
    }

    [Fact]
    public async Task CompositeHandle_RepeatedDisposal_IsStrictlyIdempotent()
    {
        var h1 = new MockLockHandle("res:1");
        var h2 = new MockLockHandle("res:2");
        var composite = new CompositeDistributedLockHandle(new[] { "res:1", "res:2" }, new[] { h1, h2 });

        for (int i = 0; i < 10; i++)
        {
            await composite.DisposeAsync();
        }

        h1.DisposeCount.Should().Be(1, "Inner handle 1 must be disposed exactly once");
        h2.DisposeCount.Should().Be(1, "Inner handle 2 must be disposed exactly once");
        composite.HandleLostToken.IsCancellationRequested.Should().BeFalse();
    }

    [Fact]
    public async Task CompositeHandle_ConcurrentDisposal50Tasks_DisposesInnerHandlesExactlyOnce()
    {
        var h1 = new MockLockHandle("res:1");
        var h2 = new MockLockHandle("res:2");
        var composite = new CompositeDistributedLockHandle(new[] { "res:1", "res:2" }, new[] { h1, h2 });

        var tasks = Enumerable.Range(0, 50).Select(_ => Task.Run(async () =>
        {
            await composite.DisposeAsync();
        })).ToArray();

        await Task.WhenAll(tasks);

        h1.DisposeCount.Should().Be(1);
        h2.DisposeCount.Should().Be(1);
        composite.HandleLostToken.IsCancellationRequested.Should().BeFalse();
    }

    [Fact]
    public async Task CompositeHandle_FaultToleranceDuringUnwind_DisposesAllInnerHandlesEvenIfOneThrows()
    {
        var disposedResources = new ConcurrentQueue<string>();

        var h1 = new MockLockHandle("res:1", onDispose: () => { disposedResources.Enqueue("res:1"); return ValueTask.CompletedTask; });
        var h2 = new MockLockHandle("res:2", onDispose: () => { disposedResources.Enqueue("res:2"); throw new InvalidOperationException("DB explosion on release"); });
        var h3 = new MockLockHandle("res:3", onDispose: () => { disposedResources.Enqueue("res:3"); return ValueTask.CompletedTask; });

        var composite = new CompositeDistributedLockHandle(new[] { "res:1", "res:2", "res:3" }, new[] { h1, h2, h3 });

        // Unwind is LIFO: h3 first, then h2 (which throws), then h1 MUST STILL be disposed!
        var act = () => composite.DisposeAsync().AsTask();
        await act.Should().NotThrowAsync();

        h1.DisposeCount.Should().Be(1, "h1 must still be disposed despite h2 throwing");
        h2.DisposeCount.Should().Be(1);
        h3.DisposeCount.Should().Be(1);

        disposedResources.ToList().Should().Equal("res:3", "res:2", "res:1");
    }

    [Fact]
    public async Task CompositeHandle_ZeroHandles_HandlesGracefully()
    {
        var composite = new CompositeDistributedLockHandle(Array.Empty<string>(), Array.Empty<IDistributedLockHandle>());

        composite.ResourceId.Should().Be(string.Empty);
        composite.FencingToken.Should().BeNull();
        composite.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        await composite.DisposeAsync();
        composite.HandleLostToken.IsCancellationRequested.Should().BeFalse();
        var act = () => composite.HandleLostToken.WaitHandle;
        act.Should().NotThrow<ObjectDisposedException>();
    }

    #endregion

    #region 2. AsyncDisposableHandleAdapter Lifecycle Invariants

    [Fact]
    public async Task AsyncDisposableHandleAdapter_DefaultScenario_DisposesUnderlyingHandleExactlyOnce()
    {
        var mockDisposable = new MockLockHandle("res:inner");
        var adapterType = typeof(IDistributedLockHandle).Assembly.GetType("EricksonLopez.DistributedLock.Abstractions.AsyncDisposableHandleAdapter");
        adapterType.Should().NotBeNull();

        var adapter = (IDistributedLockHandle)Activator.CreateInstance(adapterType!, mockDisposable, "res:adapter")!;
        adapter.ResourceId.Should().Be("res:adapter");
        adapter.HandleLostToken.Should().Be(CancellationToken.None);
        adapter.LockId.Should().Be(0);

        await adapter.DisposeAsync();
        mockDisposable.DisposeCount.Should().Be(1);
    }

    #endregion
}
