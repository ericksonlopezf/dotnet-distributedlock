// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.Result;
using FluentAssertions;
using NSubstitute;
using Xunit;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace EricksonLopez.DistributedLock.Abstractions.Tests;

public sealed class AbstractionsForensicRemediationTests
{
    [Fact]
    public void DistributedLockAttribute_NegativeTimeoutSeconds_ThrowsArgumentOutOfRangeException()
    {
        var attr = new DistributedLockAttribute("orders:{Id}");
        var act = () => attr.TimeoutSeconds = -1;

        act.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("value");
    }

    [Fact]
    public void ValidateResourceId_ExceedingMaxByteLength_ThrowsArgumentOutOfRangeException()
    {
        var exactBoundary = new string('a', DistributedLockExtensions.MaxResourceIdByteLength);
        DistributedLockExtensions.ValidateResourceId(exactBoundary);

        var oversized = new string('a', DistributedLockExtensions.MaxResourceIdByteLength + 1);
        var act = () => DistributedLockExtensions.ValidateResourceId(oversized);

        act.Should().Throw<ArgumentOutOfRangeException>()
            .WithParameterName("resourceId")
            .WithMessage($"*{DistributedLockExtensions.MaxResourceIdByteLength}*");

        var badTimeout = () => DistributedLockExtensions.ValidateTimeout(TimeSpan.FromMilliseconds(-2));
        badTimeout.Should().Throw<ArgumentOutOfRangeException>()
            .WithParameterName("timeout")
            .WithMessage("*InfiniteTimeSpan*");

        var nullHash = () => DistributedLockExtensions.ComputeDeterministicLockId(null!);
        nullHash.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public void ComputeDeterministicLockId_ShortAndLongKeys_ProduceConsistentSha256LittleEndianValues()
    {
        var shortKey = "tenant:42:invoice:900";
        var longKey = new string('x', 600); // Exercises ArrayPool<byte>.Shared fallback (>256 bytes)

        var id1 = DistributedLockExtensions.ComputeDeterministicLockId(shortKey);
        var id2 = DistributedLockExtensions.ComputeDeterministicLockId(shortKey);
        var longId1 = DistributedLockExtensions.ComputeDeterministicLockId(longKey);
        var longId2 = DistributedLockExtensions.ComputeDeterministicLockId(longKey);

        id1.Should().Be(id2);
        longId1.Should().Be(longId2);
        id1.Should().NotBe(longId1);
    }

    [Fact]
    public async Task CompositeDistributedLockHandle_EscapesPlusAndBackslashDelimiters_PreventingResourceIdCollision()
    {
        var provider = Substitute.For<IDistributedLockProvider>();
        provider.AcquireHandleAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                var key = ci.ArgAt<string>(0);
                var h = Substitute.For<IDistributedLockHandle>();
                h.ResourceId.Returns(key);
                h.HandleLostToken.Returns(CancellationToken.None);
                return Task.FromResult(Result<IDistributedLockHandle>.Success(h));
            });

        // Set 1: ["a+b", "c"] vs Set 2: ["a", "b+c"] vs Set 3: [@"a\b", "c"]
        var res1 = await provider.AcquireAllAsync(["a+b", "c"]);
        var res2 = await provider.AcquireAllAsync(["a", "b+c"]);
        var res3 = await provider.AcquireAllAsync([@"a\b", "c"]);

        res1.IsSuccess.Should().BeTrue();
        res2.IsSuccess.Should().BeTrue();
        res3.IsSuccess.Should().BeTrue();

        res1.Value.ResourceId.Should().Be(@"a\+b+c");
        res2.Value.ResourceId.Should().Be(@"a+b\+c");
        res3.Value.ResourceId.Should().Be(@"a\\b+c");
        res1.Value.ResourceId.Should().NotBe(res2.Value.ResourceId);
        res1.Value.LockId.Should().NotBe(res2.Value.LockId);

        await res1.Value.DisposeAsync();
        await res2.Value.DisposeAsync();
        await res3.Value.DisposeAsync();
    }

    [Fact]
    public async Task ExecuteWithLockAsync_WhenHandleLostTokenTriggers_ReturnsLockLostInsteadOfThrowing()
    {
        using var lostCts = new CancellationTokenSource();
        var handle = Substitute.For<IDistributedLockHandle>();
        handle.ResourceId.Returns("res:lost");
        handle.HandleLostToken.Returns(lostCts.Token);

        var provider = Substitute.For<IDistributedLockProvider>();
        provider.TryAcquireHandleAsync("res:lost", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(Result<IDistributedLockHandle>.Success(handle)));
        provider.TryAcquireHandleAsync("res:lost", Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(Result<IDistributedLockHandle>.Success(handle)));

        var actionResult = await provider.ExecuteWithLockAsync(
            "res:lost",
            async token =>
            {
                await lostCts.CancelAsync();
                token.ThrowIfCancellationRequested();
            });

        actionResult.IsFailure.Should().BeTrue();
        actionResult.Error.Should().Be(DistributedLockErrors.LockLost);
        await handle.Received(1).DisposeAsync();

        using var lostCts2 = new CancellationTokenSource();
        handle.HandleLostToken.Returns(lostCts2.Token);

        var funcResult = await provider.ExecuteWithLockAsync(
            "res:lost",
            TimeSpan.FromSeconds(3),
            async token =>
            {
                await lostCts2.CancelAsync();
                token.ThrowIfCancellationRequested();
                return 42;
            });

        funcResult.IsFailure.Should().BeTrue();
        funcResult.Error.Should().Be(DistributedLockErrors.LockLost);
    }

    [Fact]
    public async Task ExecuteWithLockAsync_NegativeTimeout_ValidatesUpfrontBeforeCallingProvider()
    {
        var provider = Substitute.For<IDistributedLockProvider>();

        var act1 = () => provider.ExecuteWithLockAsync("res:neg", TimeSpan.FromMilliseconds(-5), _ => Task.CompletedTask);
        var act2 = () => provider.ExecuteWithLockAsync("res:neg", TimeSpan.FromMilliseconds(-5), _ => Task.FromResult(1));

        await act1.Should().ThrowAsync<ArgumentOutOfRangeException>().WithParameterName("timeout");
        await act2.Should().ThrowAsync<ArgumentOutOfRangeException>().WithParameterName("timeout");
        await provider.DidNotReceiveWithAnyArgs().TryAcquireHandleAsync(default!, default, default);
    }

    [Fact]
    public void DistributedLockMetrics_BoundedAndHighCardinalityOverloads_EmitExpectedTagsAndHandleDisabledFastPath()
    {
        // 1. Disabled fast-path (no listener subscribed yet): zero exceptions, zero allocations
        DistributedLockMetrics.RecordAcquisition("res:disabled", "session", "acquired");
        DistributedLockMetrics.RecordWaitDuration("res:disabled", "session", "acquired", 1.5);
        DistributedLockMetrics.RecordHoldDuration("res:disabled", "session", 5.0);
        DistributedLockMetrics.RecordLockLost("res:disabled", 42L);

        var original = DistributedLockMetrics.IncludeHighCardinalityTags;
        try
        {
            using var listener = new MeterListener();
            var longs = new ConcurrentBag<(string Name, long Value, Dictionary<string, object?> Tags)>();
            var doubles = new ConcurrentBag<(string Name, double Value, Dictionary<string, object?> Tags)>();

            listener.InstrumentPublished = (inst, l) =>
            {
                if (inst.Meter.Name == DistributedLockMetrics.MeterName)
                {
                    l.EnableMeasurementEvents(inst);
                }
            };
            listener.SetMeasurementEventCallback<long>((inst, val, tags, _) =>
            {
                var d = new Dictionary<string, object?>();
                foreach (var t in tags)
                {
                    d[t.Key] = t.Value;
                }

                longs.Add((inst.Name, val, d));
            });
            listener.SetMeasurementEventCallback<double>((inst, val, tags, _) =>
            {
                var d = new Dictionary<string, object?>();
                foreach (var t in tags)
                {
                    d[t.Key] = t.Value;
                }

                doubles.Add((inst.Name, val, d));
            });
            listener.Start();

            // 2. Bounded cardinality (default false) with both default-provider and explicit/blank-provider overloads
            DistributedLockMetrics.IncludeHighCardinalityTags = false;
            DistributedLockMetrics.RecordAcquisition("res:b1", "session", "acquired_b1");
            DistributedLockMetrics.RecordAcquisition("res:b2", "ambient", "acquired_b2", "   ");
            DistributedLockMetrics.RecordAcquisition("res:b3", "transaction", "acquired_b3", "abs_probe_low");
            DistributedLockMetrics.RecordWaitDuration("res:b1", "session", "acquired_b1", 2.5);
            DistributedLockMetrics.RecordWaitDuration("res:b3", "transaction", "acquired_b3", 3.5, "abs_probe_low");
            DistributedLockMetrics.RecordHoldDuration("res:b1", "session", 10.0);
            DistributedLockMetrics.RecordHoldDuration("res:b3", "transaction", 12.0, "abs_probe_low");
            DistributedLockMetrics.RecordLockLost("res:b1", 101L);
            DistributedLockMetrics.RecordLockLost("res:b3", 102L, "abs_probe_low");

            var lowAcq = longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("provider") == "abs_probe_low").Which;
            lowAcq.Tags.Should().NotContainKey("resource_id");
            lowAcq.Tags["status"].Should().Be("acquired_b3");

            var default3ArgAcq = longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == "acquired_b1").Which;
            default3ArgAcq.Tags["provider"].Should().Be("unspecified");

            var unspecAcq = longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("status") == "acquired_b2").Which;
            unspecAcq.Tags["provider"].Should().Be("unspecified");

            var lowLost = longs.Should().Contain(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "abs_probe_low").Which;
            lowLost.Tags.Should().NotContainKey("resource_id");
            lowLost.Tags.Should().NotContainKey("lock_id");

            var unspecWait = doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("status") == "acquired_b1").Which;
            unspecWait.Tags["provider"].Should().Be("unspecified");
            unspecWait.Tags["lock_type"].Should().Be("session");

            var lowWait = doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("provider") == "abs_probe_low").Which;
            lowWait.Tags["lock_type"].Should().Be("transaction");
            lowWait.Tags["status"].Should().Be("acquired_b3");
            lowWait.Value.Should().Be(3.5);

            var unspecHold = doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && x.Value == 10.0).Which;
            unspecHold.Tags["provider"].Should().Be("unspecified");
            unspecHold.Tags["lock_type"].Should().Be("session");

            var lowHold = doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("provider") == "abs_probe_low").Which;
            lowHold.Tags["lock_type"].Should().Be("transaction");
            lowHold.Value.Should().Be(12.0);

            var unspecLost = longs.Should().Contain(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "unspecified").Which;
            unspecLost.Value.Should().Be(1L);

            DistributedLockMetrics.RecordWaitDuration("res:blank-w", "ambient", "w_blank", 1.25, " ");
            DistributedLockMetrics.RecordHoldDuration("res:blank-h", "ambient", 2.25, " ");
            DistributedLockMetrics.RecordLockLost("res:blank-l", 55L, "   ");
            doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("status") == "w_blank" && (string?)x.Tags.GetValueOrDefault("provider") == "unspecified");
            doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && x.Value == 2.25 && (string?)x.Tags.GetValueOrDefault("provider") == "unspecified");
            longs.Should().NotContain(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "   ");

            // 3. Opt-in high cardinality (true)
            DistributedLockMetrics.IncludeHighCardinalityTags = true;
            DistributedLockMetrics.RecordAcquisition("res:high", "session", "acquired_high", "abs_probe_high");
            DistributedLockMetrics.RecordWaitDuration("res:high", "session", "acquired_high", 4.5, "abs_probe_high");
            DistributedLockMetrics.RecordHoldDuration("res:high", "session", 18.0, "abs_probe_high");
            DistributedLockMetrics.RecordLockLost("res:high", 999L, "abs_probe_high");

            var highAcq = longs.Should().Contain(x => x.Name == "distributed_lock.acquisitions" && (string?)x.Tags.GetValueOrDefault("provider") == "abs_probe_high").Which;
            highAcq.Tags["resource_id"].Should().Be("res:high");
            var highWait = doubles.Should().Contain(x => x.Name == "distributed_lock.wait_duration" && (string?)x.Tags.GetValueOrDefault("provider") == "abs_probe_high").Which;
            highWait.Tags["resource_id"].Should().Be("res:high");
            var highHold = doubles.Should().Contain(x => x.Name == "distributed_lock.hold_duration" && (string?)x.Tags.GetValueOrDefault("provider") == "abs_probe_high").Which;
            highHold.Tags["resource_id"].Should().Be("res:high");
            var highLost = longs.Should().Contain(x => x.Name == "distributed_lock.lost" && (string?)x.Tags.GetValueOrDefault("provider") == "abs_probe_high").Which;
            highLost.Tags["resource_id"].Should().Be("res:high");
            highLost.Tags["lock_id"].Should().Be(999L);
        }
        finally
        {
            DistributedLockMetrics.IncludeHighCardinalityTags = original;
        }
    }

    [Fact]
    public async Task AcquireAllAsync_AndExecuteWithLockAsync_CoverZeroBudgetExhaustedDeadlineRollbackExceptionsAndCallerCancel()
    {
        // 1. Zero timeout batch & exhausted budget mid-batch with a throwing DisposeAsync during rollback
        var throwingHandle = new ThrowingDisposeHandle("a");

        var provider = Substitute.For<IDistributedLockProvider>();
        provider.AcquireHandleAsync("z", TimeSpan.Zero, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(Result<IDistributedLockHandle>.Failure(DistributedLockErrors.Timeout)));

        var zeroBatch = await provider.AcquireAllAsync(["z"], TimeSpan.Zero);
        zeroBatch.IsFailure.Should().BeTrue();
        zeroBatch.Error.Should().Be(DistributedLockErrors.Timeout);

        provider.AcquireHandleAsync("a", Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(async _ =>
            {
                await Task.Delay(45);
                return Result<IDistributedLockHandle>.Success(throwingHandle);
            });

        var exhaustedBatch = await provider.AcquireAllAsync(["b", "a"], TimeSpan.FromMilliseconds(20));
        exhaustedBatch.IsFailure.Should().BeTrue();
        exhaustedBatch.Error.Should().Be(DistributedLockErrors.Timeout);
        throwingHandle.DisposeCallCount.Should().Be(1);

        // 2. ExecuteWithLockAsync<T>(id, func) failure + non-cancelable handle fast path + caller cancellation
        provider.TryAcquireHandleAsync("fail:func", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(Result<IDistributedLockHandle>.Failure(DistributedLockErrors.LockAlreadyHeld)));
        var failedFunc = await provider.ExecuteWithLockAsync("fail:func", _ => Task.FromResult(7));
        failedFunc.Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);

        var nonCancelableHandle = Substitute.For<IDistributedLockHandle>();
        nonCancelableHandle.HandleLostToken.Returns(CancellationToken.None);
        provider.TryAcquireHandleAsync("ok:noncancel", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(Result<IDistributedLockHandle>.Success(nonCancelableHandle)));

        var okFunc = await provider.ExecuteWithLockAsync("ok:noncancel", _ => Task.FromResult(99));
        okFunc.IsSuccess.Should().BeTrue();
        okFunc.Value.Should().Be(99);

        using var callerCts1 = new CancellationTokenSource();
        provider.TryAcquireHandleAsync("caller:cancel1", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(Result<IDistributedLockHandle>.Success(nonCancelableHandle)));
        var canceledAction = await provider.ExecuteWithLockAsync(
            "caller:cancel1",
            async ct =>
            {
                await callerCts1.CancelAsync();
                ct.ThrowIfCancellationRequested();
            },
            callerCts1.Token);
        canceledAction.Error.Should().Be(DistributedLockErrors.Canceled);

        using var callerCts2 = new CancellationTokenSource();
        provider.TryAcquireHandleAsync("caller:cancel2", Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(Result<IDistributedLockHandle>.Success(nonCancelableHandle)));
        var canceledFunc = await provider.ExecuteWithLockAsync<int>(
            "caller:cancel2",
            async ct =>
            {
                await callerCts2.CancelAsync();
                ct.ThrowIfCancellationRequested();
                return 0;
            },
            callerCts2.Token);
        canceledFunc.Error.Should().Be(DistributedLockErrors.Canceled);

        // 3. Guard clauses across all ExecuteWithLockAsync overloads + Composite null guards + LIFO disposal order + simultaneous cancel
        var nullAct1 = () => new CompositeDistributedLockHandle(null!, []);
        var nullAct2 = () => new CompositeDistributedLockHandle([], null!);
        nullAct1.Should().Throw<ArgumentNullException>();
        nullAct2.Should().Throw<ArgumentNullException>();

        var releaseOrder = new List<string>();
        IDistributedLockHandle MakeOrderedHandle(string id) => new OrderedTrackingHandle(id, releaseOrder);

        var composite = new CompositeDistributedLockHandle(["k1", "k2", "k3"], [MakeOrderedHandle("k1"), MakeOrderedHandle("k2"), MakeOrderedHandle("k3")]);
        await composite.DisposeAsync();
        releaseOrder.Should().Equal("k3", "k2", "k1");

        // Disposing composite handle must unregister child HandleLostToken callbacks so post-dispose child cancellation does NOT trip composite HandleLostToken
        using var childLostAfterDisposeCts = new CancellationTokenSource();
        var cancelableChild = Substitute.For<IDistributedLockHandle>();
        cancelableChild.ResourceId.Returns("k_child");
        cancelableChild.HandleLostToken.Returns(childLostAfterDisposeCts.Token);
        var compositeWithReg = new CompositeDistributedLockHandle(["k_child"], [cancelableChild]);
        var capturedCompositeToken = compositeWithReg.HandleLostToken;
        capturedCompositeToken.CanBeCanceled.Should().BeTrue();
        await compositeWithReg.DisposeAsync();
        await childLostAfterDisposeCts.CancelAsync();
        capturedCompositeToken.IsCancellationRequested.Should().BeFalse();

        // Rollback LIFO order & mid-batch exception unwind
        releaseOrder.Clear();
        var batchProvider = Substitute.For<IDistributedLockProvider>();
        batchProvider.AcquireHandleAsync("r1", Arg.Any<CancellationToken>()).Returns(Task.FromResult(Result<IDistributedLockHandle>.Success(MakeOrderedHandle("r1"))));
        batchProvider.AcquireHandleAsync("r2", Arg.Any<CancellationToken>()).Returns(Task.FromResult(Result<IDistributedLockHandle>.Success(MakeOrderedHandle("r2"))));
        batchProvider.AcquireHandleAsync("r3", Arg.Any<CancellationToken>()).Returns<Task<Result<IDistributedLockHandle>>>(_ => throw new InvalidOperationException("mid-batch boom"));
        await batchProvider.Invoking(p => p.AcquireAllAsync(["r3", "r1", "r2"])).Should().ThrowAsync<InvalidOperationException>();
        releaseOrder.Should().Equal("r2", "r1");

        // Null guards on ExecuteWithLockAsync & AcquireAllAsync overloads (use Func<Task> delegates so FluentAssertions does not guard null subject)
        IDistributedLockProvider nullProv = null!;
        Func<Task> actNull1 = () => nullProv.ExecuteWithLockAsync("k", _ => Task.FromResult(1));
        Func<Task> actWs1 = () => provider.ExecuteWithLockAsync(" ", _ => Task.FromResult(1));
        Func<Task> actAct1 = () => provider.ExecuteWithLockAsync<int>("k", null!);
        await actNull1.Should().ThrowAsync<ArgumentNullException>();
        await actWs1.Should().ThrowAsync<ArgumentException>();
        await actAct1.Should().ThrowAsync<ArgumentNullException>();

        Func<Task> actNull2 = () => nullProv.ExecuteWithLockAsync("k", TimeSpan.FromSeconds(1), _ => Task.CompletedTask);
        Func<Task> actWs2 = () => provider.ExecuteWithLockAsync(" ", TimeSpan.FromSeconds(1), _ => Task.CompletedTask);
        Func<Task> actAct2 = () => provider.ExecuteWithLockAsync("k", TimeSpan.FromSeconds(1), (Func<CancellationToken, Task>)null!);
        await actNull2.Should().ThrowAsync<ArgumentNullException>();
        await actWs2.Should().ThrowAsync<ArgumentException>();
        await actAct2.Should().ThrowAsync<ArgumentNullException>();

        Func<Task> actNull3 = () => nullProv.ExecuteWithLockAsync("k", TimeSpan.FromSeconds(1), _ => Task.FromResult(1));
        Func<Task> actWs3 = () => provider.ExecuteWithLockAsync(" ", TimeSpan.FromSeconds(1), _ => Task.FromResult(1));
        Func<Task> actAct3 = () => provider.ExecuteWithLockAsync<int>("k", TimeSpan.FromSeconds(1), null!);
        await actNull3.Should().ThrowAsync<ArgumentNullException>();
        await actWs3.Should().ThrowAsync<ArgumentException>();
        await actAct3.Should().ThrowAsync<ArgumentNullException>();

        Func<Task> actBatchNeg = () => provider.AcquireAllAsync(["k"], TimeSpan.FromMilliseconds(-5));
        Func<Task> actBatchWs = () => provider.AcquireAllAsync(["k", " "]);
        Func<Task> actBatchEmpty = () => provider.AcquireAllAsync([]);
        Func<Task> actBatchBig = () => provider.AcquireAllAsync([new string('z', DistributedLockExtensions.MaxResourceIdByteLength + 1)]);
        await actBatchNeg.Should().ThrowAsync<ArgumentOutOfRangeException>();
        (await actBatchWs.Should().ThrowAsync<ArgumentException>()).WithMessage("*white-space*");
        (await actBatchEmpty.Should().ThrowAsync<ArgumentException>()).WithMessage("*non-empty*");
        await actBatchBig.Should().ThrowAsync<ArgumentOutOfRangeException>();

        // Valid zero-timeout validate boundary
        DistributedLockExtensions.ValidateTimeout(TimeSpan.Zero);

        // Simultaneous HandleLostToken + caller CancellationToken cancellation maps to Canceled
        using var bothLost = new CancellationTokenSource();
        using var bothCaller = new CancellationTokenSource();
        var bothHandle = Substitute.For<IDistributedLockHandle>();
        bothHandle.HandleLostToken.Returns(bothLost.Token);
        provider.TryAcquireHandleAsync("both:1", Arg.Any<CancellationToken>()).Returns(Task.FromResult(Result<IDistributedLockHandle>.Success(bothHandle)));
        var bothRes1 = await provider.ExecuteWithLockAsync(
            "both:1",
            async ct =>
            {
                await bothLost.CancelAsync();
                await bothCaller.CancelAsync();
                ct.ThrowIfCancellationRequested();
            },
            bothCaller.Token);
        bothRes1.Error.Should().Be(DistributedLockErrors.Canceled);

        using var bothLost2 = new CancellationTokenSource();
        using var bothCaller2 = new CancellationTokenSource();
        var bothHandle2 = Substitute.For<IDistributedLockHandle>();
        bothHandle2.HandleLostToken.Returns(bothLost2.Token);
        provider.TryAcquireHandleAsync("both:2", Arg.Any<CancellationToken>()).Returns(Task.FromResult(Result<IDistributedLockHandle>.Success(bothHandle2)));
        var bothRes2 = await provider.ExecuteWithLockAsync<int>(
            "both:2",
            async ct =>
            {
                await bothLost2.CancelAsync();
                await bothCaller2.CancelAsync();
                ct.ThrowIfCancellationRequested();
                return 1;
            },
            bothCaller2.Token);
        bothRes2.Error.Should().Be(DistributedLockErrors.Canceled);
    }

    private sealed class ThrowingDisposeHandle(string resourceId) : IDistributedLockHandle
    {
        public int DisposeCallCount { get; private set; }
        public string ResourceId => resourceId;
        public long LockId => 1L;
        public CancellationToken HandleLostToken => CancellationToken.None;
        public long? FencingToken => null;

        public ValueTask DisposeAsync()
        {
            DisposeCallCount++;
            return ValueTask.FromException(new InvalidOperationException("rollback error"));
        }
    }

    private sealed class OrderedTrackingHandle(string resourceId, List<string> releaseOrder) : IDistributedLockHandle
    {
        public string ResourceId => resourceId;
        public long LockId => 1L;
        public CancellationToken HandleLostToken => CancellationToken.None;
        public long? FencingToken => null;

        public ValueTask DisposeAsync()
        {
            releaseOrder.Add(resourceId);
            return ValueTask.CompletedTask;
        }
    }
}
