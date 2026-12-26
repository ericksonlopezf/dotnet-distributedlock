// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using StackExchange.Redis;
using Xunit;

namespace EricksonLopez.DistributedLock.Redis.Tests;

public sealed class RedisMutationKillingTests
{
    [Fact]
    public void AddRedisDistributedLock_NullServicesAndKeyPrefixMessage_EnforceExactGuards()
    {
        IServiceCollection? nullServices = null;

        Action actMux = () => nullServices!.AddRedisDistributedLock((IConnectionMultiplexer)null!);
        actMux.Should().Throw<ArgumentNullException>().Which.ParamName.Should().Be("services");

        Action actNoMux = () => nullServices!.AddRedisDistributedLock();
        actNoMux.Should().Throw<ArgumentNullException>().Which.ParamName.Should().Be("services");

        var opts = new RedisLockOptions { KeyPrefix = null! };
        Action actValidate = () => opts.Validate();
        actValidate.Should().Throw<ArgumentNullException>().WithMessage("*KeyPrefix cannot be null*");
    }

    [Fact]
    public async Task TryAcquireHandleAsync_PreCanceledAndAcquiredAndHeld_RecordExactMetrics()
    {
        var mux = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        mux.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);
        var logger = new RecordingLogger<RedisDistributedLockProvider>();
        var provider = new RedisDistributedLockProvider(mux, logger, new RedisLockOptions { KeepaliveCadence = null });

        using (var metrics = new MetricsRecorder())
        {
            using var cts = new CancellationTokenSource();
            await cts.CancelAsync();
            (await provider.TryAcquireHandleAsync("redis:m-pre", cts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        using (var metrics = new MetricsRecorder())
        {
            db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
                .Returns(Task.FromResult(true));
            var res = await provider.TryAcquireHandleAsync("redis:m-ok");
            res.IsSuccess.Should().BeTrue();
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            metrics.Doubles.Should().Contain(m =>
                m.Name == "distributed_lock.wait_duration" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await res.Value.DisposeAsync();
        }

        using (var metrics = new MetricsRecorder())
        {
            db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
                .Returns(Task.FromResult(false));
            (await provider.TryAcquireHandleAsync("redis:m-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
            metrics.Doubles.Should().Contain(m =>
                m.Name == "distributed_lock.wait_duration" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAlreadyHeld);
        }

        using (var metrics = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
                .Returns<Task<bool>>(_ =>
                {
                    midCts.Cancel();
                    return Task.FromException<bool>(new OperationCanceledException(midCts.Token));
                });
            (await provider.TryAcquireHandleAsync("redis:m-mid", midCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        // 5. 3-arg pre-canceled token records StatusCanceled before probing
        using (var metrics = new MetricsRecorder())
        {
            using var preTimedCts = new CancellationTokenSource();
            await preTimedCts.CancelAsync();
            (await provider.TryAcquireHandleAsync("redis:poll-pre3", TimeSpan.FromSeconds(1), preTimedCts.Token))
                .Error.Should().Be(DistributedLockErrors.Canceled);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }
    }

    [Fact]
    public async Task PollAcquireAsync_AllOutcomesAndInFlightCancellation_RecordLogsAndMetrics()
    {
        var mux = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        mux.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);
        var logger = new RecordingLogger<RedisDistributedLockProvider>();
        var provider = new RedisDistributedLockProvider(
            mux,
            logger,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.FromMilliseconds(10),
                MaxRetryInterval = TimeSpan.FromMilliseconds(20),
                BackoffJitter = false
            });

        // 1. Poll acquired
        using (var metrics = new MetricsRecorder())
        {
            var calls = 0;
            db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
                .Returns(_ => Task.FromResult(++calls >= 2));
            var ok = await provider.TryAcquireHandleAsync("redis:poll-ok", TimeSpan.FromMilliseconds(500));
            ok.IsSuccess.Should().BeTrue();
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            metrics.Doubles.Should().Contain(m =>
                m.Name == "distributed_lock.wait_duration" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusAcquired);
            await ok.Value.DisposeAsync();
        }

        // 2. Poll timeout
        using (var metrics = new MetricsRecorder())
        {
            db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
                .Returns(Task.FromResult(false));
            (await provider.TryAcquireHandleAsync("redis:poll-to", TimeSpan.FromMilliseconds(35))).Error.Should().Be(DistributedLockErrors.Timeout);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
            metrics.Doubles.Should().Contain(m =>
                m.Name == "distributed_lock.wait_duration" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusTimeout);
        }

        // 3. Poll error
        using (var metrics = new MetricsRecorder())
        {
            db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
                .Returns<Task<bool>>(_ => Task.FromException<bool>(new InvalidOperationException("poll boom")));
            await FluentActions.Awaiting(() => provider.TryAcquireHandleAsync("redis:poll-err", TimeSpan.FromMilliseconds(50)))
                .Should().ThrowAsync<InvalidOperationException>();
            logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("Unexpected error acquiring Redis lock", StringComparison.Ordinal));
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusError);
        }

        // 4. Mid-flight cancel inside GetDatabase() hits TryAcquireSingleProbeAsync ThrowIfCancellationRequested + PollAcquire catch
        using (var metrics = new MetricsRecorder())
        {
            using var midCts = new CancellationTokenSource();
            var cancelDb = Substitute.For<IDatabase>();
            cancelDb.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
                .Returns(Task.FromResult(false));
            var cancelMux = Substitute.For<IConnectionMultiplexer>();
            cancelMux.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(_ =>
            {
                midCts.Cancel();
                return cancelDb;
            });
            var cancelProvider = new RedisDistributedLockProvider(cancelMux, logger, new RedisLockOptions { KeepaliveCadence = null });
            (await cancelProvider.TryAcquireHandleAsync("redis:poll-midcancel", TimeSpan.FromMilliseconds(100), midCts.Token))
                .Error.Should().Be(DistributedLockErrors.Canceled);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }

        // 5. 3-arg pre-canceled token records StatusCanceled before probing
        using (var metrics = new MetricsRecorder())
        {
            using var preTimedCts = new CancellationTokenSource();
            await preTimedCts.CancelAsync();
            (await provider.TryAcquireHandleAsync("redis:poll-pre3", TimeSpan.FromSeconds(1), preTimedCts.Token))
                .Error.Should().Be(DistributedLockErrors.Canceled);
            metrics.Longs.Should().Contain(m =>
                m.Name == "distributed_lock.acquisitions" &&
                (string?)m.Tags.GetValueOrDefault("provider") == "redis" &&
                (string?)m.Tags.GetValueOrDefault("status") == DistributedLockMetrics.StatusCanceled);
        }
    }

    [Fact]
    public async Task PollAcquireAsync_BackoffRemainingClampAndMaxCap_BehavesDeterministically()
    {
        var mux = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        mux.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(false));

        // 1. Large RetryInterval (500ms) with short timeout (60ms) clamps remaining delay instead of sleeping 500ms
        var clampProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.FromMilliseconds(1200),
                MaxRetryInterval = TimeSpan.FromMilliseconds(1200),
                BackoffJitter = false
            });

        var sw = Stopwatch.StartNew();
        var res = await clampProvider.TryAcquireHandleAsync("redis:clamp", TimeSpan.FromMilliseconds(60));
        sw.Stop();
        res.Error.Should().Be(DistributedLockErrors.Timeout);
        sw.Elapsed.Should().BeLessThan(TimeSpan.FromMilliseconds(950));

        // 2. RetryInterval = TimeSpan.Zero falls back to 50ms default & Min(1, 50) guard kills Math.Min mutant
        var zeroRetryProbes = 0;
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ =>
            {
                Interlocked.Increment(ref zeroRetryProbes);
                return Task.FromResult(false);
            });
        var zeroRetryProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.Zero,
                MaxRetryInterval = TimeSpan.FromMilliseconds(60),
                BackoffJitter = false
            });
        (await zeroRetryProvider.TryAcquireHandleAsync("redis:zero-retry", TimeSpan.FromMilliseconds(120)))
            .Error.Should().Be(DistributedLockErrors.Timeout);
        zeroRetryProbes.Should().BeInRange(1, 5);

        // 3. Exponential cap: RetryInterval=20ms, MaxRetryInterval=25ms over 1500ms -> bounded probes cleanly distinguish cap vs Math.Max vs /2
        var capProbes = 0;
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ =>
            {
                Interlocked.Increment(ref capProbes);
                return Task.FromResult(false);
            });
        var capProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.FromMilliseconds(20),
                MaxRetryInterval = TimeSpan.FromMilliseconds(25),
                BackoffJitter = false
            });
        (await capProvider.TryAcquireHandleAsync("redis:cap-retry", TimeSpan.FromMilliseconds(1500)))
            .Error.Should().Be(DistributedLockErrors.Timeout);
        capProbes.Should().BeInRange(10, 75);

        // 4. Unbounded AcquireHandleAsync respects backoff delay (2 delays of 80ms >= 110ms)
        var unbProbes = 0;
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ => Task.FromResult(Interlocked.Increment(ref unbProbes) >= 3));
        var unbProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.FromMilliseconds(80),
                MaxRetryInterval = TimeSpan.FromMilliseconds(80),
                BackoffJitter = false
            });
        sw.Restart();
        var unbRes = await unbProvider.AcquireHandleAsync("redis:unb");
        sw.Stop();
        unbRes.IsSuccess.Should().BeTrue();
        unbProbes.Should().Be(3);
        sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(110);
        await unbRes.Value.DisposeAsync();

        // 5. RetryInterval = 150ms (> default 50ms) and MaxRetryInterval = 50ms -> Math.Max keeps 150ms
        var exactRetryProbes = 0;
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ => Task.FromResult(Interlocked.Increment(ref exactRetryProbes) >= 2));
        var exactRetryProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.FromMilliseconds(150),
                MaxRetryInterval = TimeSpan.FromMilliseconds(50),
                BackoffJitter = false
            });
        sw.Restart();
        var exactRetryRes = await exactRetryProvider.TryAcquireHandleAsync("redis:exact-150", TimeSpan.FromSeconds(2));
        sw.Stop();
        exactRetryRes.IsSuccess.Should().BeTrue();
        sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(110);
        await exactRetryRes.Value.DisposeAsync();

        // 6. Doubling (80ms -> 160ms) vs /2 (80ms -> 40ms) over 2 retries -> >= 190ms
        var dblProbes = 0;
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ => Task.FromResult(Interlocked.Increment(ref dblProbes) >= 3));
        var dblProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.FromMilliseconds(80),
                MaxRetryInterval = TimeSpan.FromMilliseconds(320),
                BackoffJitter = false
            });
        sw.Restart();
        var dblRes = await dblProvider.TryAcquireHandleAsync("redis:dbl", TimeSpan.FromSeconds(2));
        sw.Stop();
        dblRes.IsSuccess.Should().BeTrue();
        sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(190);
        await dblRes.Value.DisposeAsync();

        // 7. When probe #1 exceeds timeout (90ms > 60ms), remaining <= 0 breaks immediately without sleeping 500ms (kills timeout + sw.Elapsed)
        var overProbes = 0;
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(async _ =>
            {
                Interlocked.Increment(ref overProbes);
                await Task.Delay(95);
                return false;
            });
        sw.Restart();
        var overRes = await clampProvider.TryAcquireHandleAsync("redis:over", TimeSpan.FromMilliseconds(60));
        sw.Stop();
        overRes.Error.Should().Be(DistributedLockErrors.Timeout);
        overProbes.Should().Be(1);
        sw.ElapsedMilliseconds.Should().BeLessThan(200);

        // 8. BackoffJitter = true varies delay within [0.75, 1.25] * 120ms across trials
        var jitterDelays = new List<double>();
        for (var trial = 0; trial < 6; trial++)
        {
            var jCount = 0;
            db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
                .Returns(_ => Task.FromResult(Interlocked.Increment(ref jCount) >= 2));
            var jProvider = new RedisDistributedLockProvider(
                mux,
                NullLogger<RedisDistributedLockProvider>.Instance,
                new RedisLockOptions
                {
                    KeepaliveCadence = null,
                    RetryInterval = TimeSpan.FromMilliseconds(120),
                    MaxRetryInterval = TimeSpan.FromMilliseconds(120),
                    BackoffJitter = true
                });
            sw.Restart();
            var jRes = await jProvider.TryAcquireHandleAsync($"redis:jit-{trial}", TimeSpan.FromSeconds(2));
            sw.Stop();
            await jRes.Value.DisposeAsync();
            jitterDelays.Add(sw.Elapsed.TotalMilliseconds);
        }

        (System.Linq.Enumerable.Max(jitterDelays) - System.Linq.Enumerable.Min(jitterDelays)).Should().BeGreaterThanOrEqualTo(3.0);
        System.Linq.Enumerable.Min(jitterDelays).Should().BeLessThan(180.0);
        System.Linq.Enumerable.Max(jitterDelays).Should().BeGreaterThan(85.0);
    }

    [Fact]
    public async Task TryAcquireSingleProbeAsync_KeepaliveCadenceScaling_ScalesWhenEqualOrGreaterThanExpiry()
    {
        var mux = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        mux.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(true));

        // 1. Default KeepaliveCadence (10s) >= DefaultExpiry (300ms) must scale down to 300/3 = 100ms and renew within 600ms (whereas 300*3=900ms or 10s would time out)
        var renewTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                var script = ci.ArgAt<string>(0);
                if (script.Contains("pexpire", StringComparison.OrdinalIgnoreCase))
                {
                    renewTcs.TrySetResult();
                }

                return Task.FromResult(RedisResult.Create((RedisValue)1, ResultType.Integer));
            });

        var scaledProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                DefaultExpiry = TimeSpan.FromMilliseconds(300)
            });

        var h1 = await scaledProvider.TryAcquireHandleAsync("redis:scale1");
        await renewTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        await h1.Value.DisposeAsync();

        // 2. KeepaliveCadence < DefaultExpiry (50ms vs 3000ms) keeps 50ms cadence (does NOT scale up to 1000ms)
        var fastTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                if (ci.ArgAt<string>(0).Contains("pexpire", StringComparison.OrdinalIgnoreCase))
                {
                    fastTcs.TrySetResult();
                }

                return Task.FromResult(RedisResult.Create((RedisValue)1, ResultType.Integer));
            });

        var unscaledProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                DefaultExpiry = TimeSpan.FromMilliseconds(3000),
                KeepaliveCadence = TimeSpan.FromMilliseconds(50)
            });

        var h2 = await unscaledProvider.TryAcquireHandleAsync("redis:scale2");
        await fastTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(600));
        await h2.Value.DisposeAsync();
    }

    [Fact]
    public async Task RedisDistributedLockHandle_KeepaliveErrorsCancellationAndDisposeErrors_EmitLogsAndMetrics()
    {
        // 1. Renewal returns 0 -> cancels HandleLostToken and breaks out (only 1 renew call)
        var db0 = Substitute.For<IDatabase>();
        var zeroCalls = 0;
        var zeroTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db0.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                if (ci.ArgAt<string>(0).Contains("pexpire", StringComparison.OrdinalIgnoreCase))
                {
                    Interlocked.Increment(ref zeroCalls);
                    zeroTcs.TrySetResult();
                    return Task.FromResult(RedisResult.Create((RedisValue)0, ResultType.Integer));
                }

                return Task.FromResult(RedisResult.Create((RedisValue)1, ResultType.Integer));
            });

        var zeroHandle = new RedisDistributedLockHandle(
            db0, "lock:z", "v", "redis:z", TimeSpan.FromSeconds(5), NullLogger.Instance, TimeSpan.FromMilliseconds(15));
        await zeroTcs.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await Task.Delay(75);
        zeroCalls.Should().Be(1);
        zeroHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await zeroHandle.DisposeAsync();

        // 2. Renewal throws exception -> logs warning, records distributed_lock.lost, breaks out (only 1 renew call)
        var dbErr = Substitute.For<IDatabase>();
        var errCalls = 0;
        var errTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        dbErr.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                if (ci.ArgAt<string>(0).Contains("pexpire", StringComparison.OrdinalIgnoreCase))
                {
                    Interlocked.Increment(ref errCalls);
                    errTcs.TrySetResult();
                    return Task.FromException<RedisResult>(new InvalidOperationException("renew boom"));
                }

                return Task.FromException<RedisResult>(new InvalidOperationException("release boom"));
            });

        var errLogger = new RecordingLogger<RedisDistributedLockHandle>();
        using (var metrics = new MetricsRecorder())
        {
            var errHandle = new RedisDistributedLockHandle(
                dbErr, "lock:e", "v", "redis:e", TimeSpan.FromSeconds(5), errLogger, TimeSpan.FromMilliseconds(15));
            await errTcs.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await Task.Delay(75);
            errCalls.Should().Be(1);
            errHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
            await errHandle.DisposeAsync();

            errLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("Redis lock renewal error", StringComparison.Ordinal));
            errLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("Error releasing Redis lock", StringComparison.Ordinal));
            metrics.Longs.Should().Contain(m => m.Name == "distributed_lock.lost" && (string?)m.Tags.GetValueOrDefault("provider") == "redis");
            metrics.Doubles.Should().Contain(m => m.Name == "distributed_lock.hold_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "redis");
        }

        // 3. DisposeAsync awaits in-flight _keepaliveTask before proceeding (kills _keepaliveTask is null & block removal)
        var dbLive = Substitute.For<IDatabase>();
        var renewStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowRenewFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        dbLive.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(async ci =>
            {
                if (ci.ArgAt<string>(0).Contains("pexpire", StringComparison.OrdinalIgnoreCase))
                {
                    renewStarted.TrySetResult();
                    await allowRenewFinish.Task;
                }

                return RedisResult.Create((RedisValue)1, ResultType.Integer);
            });

        var liveHandle = new RedisDistributedLockHandle(
            dbLive, "lock:live", "v", "redis:live", TimeSpan.FromSeconds(5), NullLogger.Instance, TimeSpan.FromMilliseconds(15));
        await renewStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var disposeTask = liveHandle.DisposeAsync().AsTask();
        await Task.Delay(50);
        disposeTask.IsCompleted.Should().BeFalse();
        allowRenewFinish.TrySetResult();
        await disposeTask.WaitAsync(TimeSpan.FromSeconds(2));
        liveHandle.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        // 4. Renewal throwing OperationCanceledException during disposal breaks cleanly without triggering HandleLostToken
        var dbCancel = Substitute.For<IDatabase>();
        var cancelStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        dbCancel.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(async ci =>
            {
                if (ci.ArgAt<string>(0).Contains("pexpire", StringComparison.OrdinalIgnoreCase))
                {
                    cancelStarted.TrySetResult();
                    await cancelGate.Task;
                    throw new OperationCanceledException();
                }

                return RedisResult.Create((RedisValue)1, ResultType.Integer);
            });

        var cancelHandle = new RedisDistributedLockHandle(
            dbCancel, "lock:oce", "v", "redis:oce", TimeSpan.FromSeconds(5), NullLogger.Instance, TimeSpan.FromMilliseconds(15));
        await cancelStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var cancelDisposeTask = cancelHandle.DisposeAsync().AsTask();
        await Task.Delay(30);
        cancelGate.TrySetResult();
        await cancelDisposeTask.WaitAsync(TimeSpan.FromSeconds(2));
        cancelHandle.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        // 5. Renewal error arriving AFTER DisposeAsync sets _isDisposed=1 does NOT cancel HandleLostToken (kills SafeCancelHandleLost guard)
        var dbLateErr = Substitute.For<IDatabase>();
        var lateStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lateGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        dbLateErr.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(async ci =>
            {
                if (ci.ArgAt<string>(0).Contains("pexpire", StringComparison.OrdinalIgnoreCase))
                {
                    lateStarted.TrySetResult();
                    await lateGate.Task;
                    throw new InvalidOperationException("late renewal failure");
                }

                return RedisResult.Create((RedisValue)1, ResultType.Integer);
            });

        var lateHandle = new RedisDistributedLockHandle(
            dbLateErr, "lock:late-err", "v", "redis:late-err", TimeSpan.FromSeconds(5), NullLogger.Instance, TimeSpan.FromMilliseconds(15));
        await lateStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var lateDisposeTask = lateHandle.DisposeAsync().AsTask();
        await Task.Delay(30);
        lateGate.TrySetResult();
        await lateDisposeTask.WaitAsync(TimeSpan.FromSeconds(2));
        lateHandle.HandleLostToken.IsCancellationRequested.Should().BeFalse();
    }

    [Fact]
    public async Task AcquireHandleAsync_UnboundedRetryAndExactCadenceEqualExpiry_WaitAndScale()
    {
        var mux = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        mux.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);

        // Isolated test for unbounded AcquireHandleAsync backoff block
        var probes = 0;
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ => Task.FromResult(Interlocked.Increment(ref probes) >= 3));
        var provider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.FromMilliseconds(80),
                MaxRetryInterval = TimeSpan.FromMilliseconds(80),
                BackoffJitter = false
            });
        var sw = Stopwatch.StartNew();
        var res = await provider.AcquireHandleAsync("redis:unb-only");
        sw.Stop();
        res.IsSuccess.Should().BeTrue();
        probes.Should().Be(3);
        sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(110);
        await res.Value.DisposeAsync();

        // Exact DefaultExpiry == default KeepaliveCadence (10s) must scale to 3.333s (< 5.5s, whereas unscaled would wait 10s)
        var renewTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(true));
        db.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                if (ci.ArgAt<string>(0).Contains("pexpire", StringComparison.OrdinalIgnoreCase))
                {
                    renewTcs.TrySetResult();
                }

                return Task.FromResult(RedisResult.Create((RedisValue)1, ResultType.Integer));
            });

        var equalProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions { DefaultExpiry = TimeSpan.FromSeconds(10) });
        var eqHandle = await equalProvider.TryAcquireHandleAsync("redis:eq-expiry");
        await renewTcs.Task.WaitAsync(TimeSpan.FromMilliseconds(5500));
        await eqHandle.Value.DisposeAsync();
    }

    [Fact]
    public async Task PollAcquireAsync_BackoffJitterEnabled_VariesDelaysWithinExpectedBand()
    {
        var mux = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        mux.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);
        var provider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.FromMilliseconds(200),
                MaxRetryInterval = TimeSpan.FromMilliseconds(200),
                BackoffJitter = true
            });

        // Warmup NSubstitute/async before timing trials
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(true));
        await (await provider.TryAcquireHandleAsync("redis:jit-warmup", TimeSpan.FromSeconds(1))).Value.DisposeAsync();

        var delays = new List<double>();
        var sw = new Stopwatch();
        for (var trial = 0; trial < 18; trial++)
        {
            var count = 0;
            db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
                .Returns(_ => Task.FromResult(Interlocked.Increment(ref count) >= 2));
            sw.Restart();
            var r = await provider.TryAcquireHandleAsync($"redis:jit-band-{trial}", TimeSpan.FromSeconds(3));
            sw.Stop();
            await r.Value.DisposeAsync();
            delays.Add(sw.Elapsed.TotalMilliseconds);
        }

        (System.Linq.Enumerable.Max(delays) - System.Linq.Enumerable.Min(delays)).Should().BeGreaterThanOrEqualTo(30.0);
        System.Linq.Enumerable.Min(delays).Should().BeLessThan(205.0);
        System.Linq.Enumerable.Max(delays).Should().BeGreaterThan(205.0);
        System.Linq.Enumerable.Average(delays).Should().BeLessThan(320.0);
    }

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Enqueue((logLevel, formatter(state, exception)));
    }

    private sealed class MetricsRecorder : IDisposable
    {
        private readonly MeterListener _listener = new();

        public ConcurrentBag<(string Name, Dictionary<string, object?> Tags)> Longs { get; } = new();
        public ConcurrentBag<(string Name, Dictionary<string, object?> Tags)> Doubles { get; } = new();

        public MetricsRecorder()
        {
            _listener.InstrumentPublished = (inst, l) =>
            {
                if (inst.Meter.Name == DistributedLockMetrics.MeterName)
                {
                    l.EnableMeasurementEvents(inst);
                }
            };
            _listener.SetMeasurementEventCallback<long>((inst, _, tags, _) =>
            {
                var d = new Dictionary<string, object?>();
                foreach (var t in tags) d[t.Key] = t.Value;
                Longs.Add((inst.Name, d));
            });
            _listener.SetMeasurementEventCallback<double>((inst, _, tags, _) =>
            {
                var d = new Dictionary<string, object?>();
                foreach (var t in tags) d[t.Key] = t.Value;
                Doubles.Add((inst.Name, d));
            });
            _listener.Start();
        }

        public void Dispose() => _listener.Dispose();
    }

    [Fact]
    public async Task RedisLockInvariants_ZeroCadenceDisposalJitterAndRetryFloor_EnforceExactBoundaries()
    {
        var mux = Substitute.For<IConnectionMultiplexer>();
        var db = Substitute.For<IDatabase>();
        mux.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(db);
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(true));

        // 1. KeepaliveCadence == TimeSpan.Zero must NOT spawn _keepaliveTask, and DisposeAsync must dispose _disposalCts
        var zeroCadenceProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions { KeepaliveCadence = TimeSpan.Zero });

        var acquired = await zeroCadenceProvider.TryAcquireHandleAsync("redis:zero-cadence");
        acquired.IsSuccess.Should().BeTrue();
        var handle = acquired.Value;

        var keepaliveTaskField = handle.GetType().GetField("_keepaliveTask", BindingFlags.NonPublic | BindingFlags.Instance)!;
        keepaliveTaskField.GetValue(handle).Should().BeNull();

        var disposalCtsField = handle.GetType().GetField("_disposalCts", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var disposalCts = (CancellationTokenSource)disposalCtsField.GetValue(handle)!;

        await handle.DisposeAsync();
        FluentActions.Invoking(() => _ = disposalCts.Token).Should().Throw<ObjectDisposedException>();

        // 2. ComputeNextBackoffDelay jitter bounds [0.75 * base, 1.25 * base] across 400 deterministic samples
        var jitterProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                BackoffJitter = true
            });

        var backoffMethod = typeof(RedisDistributedLockProvider).GetMethod(
            "ComputeNextBackoffDelay",
            BindingFlags.NonPublic | BindingFlags.Instance)!;

        for (var i = 0; i < 400; i++)
        {
            object[] args = [1000.0, 2000.0, Timeout.InfiniteTimeSpan];
            var delay = (TimeSpan)backoffMethod.Invoke(jitterProvider, args)!;
            delay.TotalMilliseconds.Should().BeInRange(750.0, 1250.0);
        }

        // 3. RetryInterval == TimeSpan.Zero falls back to 50ms (<= 7 probes in 450ms; >= 0.0 mutant loops at 1ms -> > 12 probes)
        var zeroRetryProbes = 0;
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ =>
            {
                Interlocked.Increment(ref zeroRetryProbes);
                return Task.FromResult(false);
            });

        var zeroRetryProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.Zero,
                MaxRetryInterval = TimeSpan.FromMilliseconds(500),
                BackoffJitter = false
            });

        (await zeroRetryProvider.TryAcquireHandleAsync("redis:zero-floor", TimeSpan.FromMilliseconds(450)))
            .Error.Should().Be(DistributedLockErrors.Timeout);
        zeroRetryProbes.Should().BeInRange(2, 8);

        // 4. MaxRetryInterval < RetryInterval uses Math.Max(currentIntervalMs, MaxRetryInterval) so 2 retries sleep >= 600ms
        var maxFloorProbes = 0;
        db.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ => Task.FromResult(Interlocked.Increment(ref maxFloorProbes) >= 3));

        var maxFloorProvider = new RedisDistributedLockProvider(
            mux,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.FromMilliseconds(320),
                MaxRetryInterval = TimeSpan.FromMilliseconds(5),
                BackoffJitter = false
            });

        var sw = Stopwatch.StartNew();
        var floorResult = await maxFloorProvider.AcquireHandleAsync("redis:max-floor");
        sw.Stop();
        floorResult.IsSuccess.Should().BeTrue();
        sw.Elapsed.Should().BeGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(580));
        await floorResult.Value.DisposeAsync();
    }
}
