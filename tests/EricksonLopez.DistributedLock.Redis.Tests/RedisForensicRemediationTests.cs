// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Redis;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using StackExchange.Redis;
using Xunit;

namespace EricksonLopez.DistributedLock.Redis.Tests;

public sealed class RedisForensicRemediationTests
{
    private readonly IConnectionMultiplexer _multiplexer = Substitute.For<IConnectionMultiplexer>();
    private readonly IDatabase _database = Substitute.For<IDatabase>();

    public RedisForensicRemediationTests()
    {
        _multiplexer.GetDatabase(Arg.Any<int>(), Arg.Any<object>()).Returns(_database);
    }

    [Fact]
    public void RedisLockOptions_Validate_RejectsInvalidSettings()
    {
        new RedisLockOptions { KeyPrefix = null! }.Invoking(o => o.Validate()).Should().Throw<ArgumentNullException>().WithMessage("*KeyPrefix*");
        new RedisLockOptions { DefaultExpiry = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*1 millisecond*");
        new RedisLockOptions { DefaultExpiry = TimeSpan.FromTicks(5000) }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*1 millisecond*");
        new RedisLockOptions { RetryInterval = TimeSpan.FromMilliseconds(-1) }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*negative*");
        new RedisLockOptions { MaxRetryInterval = TimeSpan.Zero }.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*greater than*");
        new RedisLockOptions { DefaultExpiry = TimeSpan.FromSeconds(5), KeepaliveCadence = TimeSpan.FromSeconds(5) }
            .Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>().WithMessage("*strictly less*");

        // Exact valid boundaries (1ms DefaultExpiry, TimeSpan.Zero KeepaliveCadence, RetryInterval = Zero)
        new RedisLockOptions
        {
            DefaultExpiry = TimeSpan.FromMilliseconds(1),
            KeepaliveCadence = TimeSpan.Zero,
            RetryInterval = TimeSpan.Zero,
            MaxRetryInterval = TimeSpan.FromMilliseconds(1)
        }.Invoking(o => o.Validate()).Should().NotThrow();

        var badCtor = () => new RedisDistributedLockProvider(_multiplexer, NullLogger<RedisDistributedLockProvider>.Instance, new RedisLockOptions { DefaultExpiry = TimeSpan.Zero });
        badCtor.Should().Throw<ArgumentOutOfRangeException>();

        // DI extension null guards & configure validation
        IServiceCollection nullServices = null!;
        Action actNullDi1 = () => nullServices.AddRedisDistributedLock(_multiplexer);
        Action actNullDi2 = () => nullServices.AddRedisDistributedLock();
        actNullDi1.Should().Throw<ArgumentNullException>();
        actNullDi2.Should().Throw<ArgumentNullException>();

        var sc = new ServiceCollection();
        sc.Invoking(s => s.AddRedisDistributedLock(_multiplexer, o => o.DefaultExpiry = TimeSpan.Zero)).Should().Throw<ArgumentOutOfRangeException>();
        sc.Invoking(s => s.AddRedisDistributedLock(o => o.DefaultExpiry = TimeSpan.Zero)).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task ConcreteAcquireWithTimeoutOverloads_AndDemandMasterFlags_AreEnforcedAcrossLifecycle()
    {
        CommandFlags setFlags = default;
        CommandFlags luaFlags = default;

        _database.StringSetAsync(
            Arg.Any<RedisKey>(),
            Arg.Any<RedisValue>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<When>(),
            Arg.Do<CommandFlags>(f => setFlags = f)).Returns(Task.FromResult(true));

        _database.ScriptEvaluateAsync(
            Arg.Any<string>(),
            Arg.Any<RedisKey[]>(),
            Arg.Any<RedisValue[]>(),
            Arg.Do<CommandFlags>(f => luaFlags = f))
            .Returns(Task.FromResult(RedisResult.Create((RedisValue)0, ResultType.Integer)));

        // Implicit default KeepaliveCadence (10s) with shorter DefaultExpiry (300ms) auto-scales to DefaultExpiry / 3
        var provider = new RedisDistributedLockProvider(
            _multiplexer,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions { DefaultExpiry = TimeSpan.FromMilliseconds(300) });

        var dispRes = await provider.AcquireAsync("redis:direct-acq", TimeSpan.FromSeconds(2));
        dispRes.IsSuccess.Should().BeTrue();
        setFlags.Should().Be(CommandFlags.DemandMaster);

        // DisposeAsync returns 0 from ReleaseLua -> exercises expired-ownership warning branch and DemandMaster flag
        await dispRes.Value.DisposeAsync();
        luaFlags.Should().Be(CommandFlags.DemandMaster);

        var infRes = await provider.AcquireAsync("redis:inf-acq", Timeout.InfiniteTimeSpan);
        infRes.IsSuccess.Should().BeTrue();
        await infRes.Value.DisposeAsync();

        var handleRes = await provider.AcquireHandleAsync("redis:handle-acq", Timeout.InfiniteTimeSpan);
        handleRes.IsSuccess.Should().BeTrue();
        await handleRes.Value.DisposeAsync();
    }

    [Fact]
    [Obsolete("Exercises StackExchange.Redis legacy overload signature mocked via NSubstitute.")]
    public async Task HandleKeepaliveAndDisposeErrors_AndProviderPollCancellationAndFailure_CoverAllBranches()
    {
        var badExpiryAct = () => new RedisDistributedLockHandle(_database, "lock:bad", "bad", "owner", TimeSpan.Zero, NullLogger.Instance, null);
        badExpiryAct.Should().Throw<ArgumentOutOfRangeException>();

        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns<Task<RedisResult>>(_ => Task.FromException<RedisResult>(new RedisServerException("ERR simulated script error")));

        var errHandle = new RedisDistributedLockHandle(
            _database,
            "lock:err",
            "err",
            "owner",
            TimeSpan.FromSeconds(5),
            NullLogger.Instance,
            keepaliveCadence: TimeSpan.FromMilliseconds(20));

        errHandle.FencingToken.Should().BeNull();
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!errHandle.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 1000)
        {
            await Task.Delay(15);
        }

        errHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await errHandle.DisposeAsync();
        await errHandle.DisposeAsync();

        // Contended polling failure + pre-cancellation + unexpected Redis exception rethrow
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(false));

        var provider = new RedisDistributedLockProvider(
            _multiplexer,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions { RetryInterval = TimeSpan.FromMilliseconds(10), MaxRetryInterval = TimeSpan.FromMilliseconds(20) });

        var failedAcq = await provider.AcquireAsync("redis:fail-to", TimeSpan.FromMilliseconds(30));
        failedAcq.Error.Should().Be(DistributedLockErrors.Timeout);

        using var preCanceled = new CancellationTokenSource();
        await preCanceled.CancelAsync();
        var preRes = await provider.TryAcquireHandleAsync("redis:precancel", TimeSpan.FromSeconds(1), preCanceled.Token);
        preRes.Error.Should().Be(DistributedLockErrors.Canceled);

        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns<Task<bool>>(_ => Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.SocketFailure, "socket down")));

        var throwAct = () => provider.TryAcquireHandleAsync("redis:boom", TimeSpan.FromMilliseconds(50));
        await throwAct.Should().ThrowAsync<RedisConnectionException>();
    }

    [Fact]
    public async Task TelemetryStructuredLoggingHandleBoundariesAndPollingRetry_DefaultScenario_KillAllObservabilityAndLifecycleMutants()
    {
        var logger = new RecordingLogger<RedisDistributedLockProvider>();
        using var listener = new MeterListener();
        var longMetrics = new ConcurrentBag<(string Name, long Val, Dictionary<string, object?> Tags)>();
        var doubleMetrics = new ConcurrentBag<(string Name, double Val, Dictionary<string, object?> Tags)>();

        listener.InstrumentPublished = (inst, l) =>
        {
            if (inst.Meter.Name == DistributedLockMetrics.MeterName)
            {
                l.EnableMeasurementEvents(inst);
            }
        };
        listener.SetMeasurementEventCallback<long>((inst, v, tags, _) =>
        {
            var d = new Dictionary<string, object?>();
            foreach (var t in tags) d[t.Key] = t.Value;
            longMetrics.Add((inst.Name, v, d));
        });
        listener.SetMeasurementEventCallback<double>((inst, v, tags, _) =>
        {
            var d = new Dictionary<string, object?>();
            foreach (var t in tags) d[t.Key] = t.Value;
            doubleMetrics.Add((inst.Name, v, d));
        });
        listener.Start();

        // Exact 1ms handle boundary passes, <1ms throws with message
        var oneMsHandle = new RedisDistributedLockHandle(_database, "lock:1ms", "owner-val", "res:1ms", TimeSpan.FromMilliseconds(1), logger, TimeSpan.Zero);
        await oneMsHandle.DisposeAsync();
        var subMsAct = () => new RedisDistributedLockHandle(_database, "lock:0ms", "owner-val", "res:0ms", TimeSpan.FromTicks(5000), logger, null);
        subMsAct.Should().Throw<ArgumentOutOfRangeException>().WithMessage("*1 millisecond*");

        var provider = new RedisDistributedLockProvider(
            _multiplexer,
            logger,
            new RedisLockOptions
            {
                DefaultExpiry = TimeSpan.FromSeconds(5),
                KeepaliveCadence = TimeSpan.FromSeconds(2),
                RetryInterval = TimeSpan.FromMilliseconds(12),
                MaxRetryInterval = TimeSpan.FromMilliseconds(25),
                BackoffJitter = false
            });

        // 1. Immediate acquire + active keepalive cancellation on DisposeAsync + debug release log
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(true));
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(RedisResult.Create((RedisValue)1, ResultType.Integer)));

        var acq = await provider.TryAcquireHandleAsync("redis:obs-ok");
        acq.IsSuccess.Should().BeTrue();
        await acq.Value.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(500));

        // 2. Immediate already_held
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(false));
        (await provider.TryAcquireHandleAsync("redis:obs-held")).Error.Should().Be(DistributedLockErrors.LockAlreadyHeld);

        // 3. Timed polling: fail once, succeed on retry 2 -> exercises PollAcquireAsync acquired logs/metrics & backoff math
        var pollCalls = 0;
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ => Task.FromResult(++pollCalls >= 2));
        var polledOk = await provider.TryAcquireHandleAsync("redis:obs-polled", TimeSpan.FromMilliseconds(250));
        polledOk.IsSuccess.Should().BeTrue();
        await polledOk.Value.DisposeAsync();

        // 4. Timed polling timeout
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(false));
        (await provider.TryAcquireHandleAsync("redis:obs-to", TimeSpan.FromMilliseconds(35))).Error.Should().Be(DistributedLockErrors.Timeout);

        // 5. Pre-canceled & in-flight canceled (2-arg & timed)
        using var preCts = new CancellationTokenSource();
        await preCts.CancelAsync();
        (await provider.TryAcquireHandleAsync("redis:obs-pre2", preCts.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        using var inflight2 = new CancellationTokenSource();
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(async _ =>
            {
                await inflight2.CancelAsync();
                inflight2.Token.ThrowIfCancellationRequested();
                return false;
            });
        (await provider.TryAcquireHandleAsync("redis:obs-inf2", inflight2.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        using var inflightPoll = new CancellationTokenSource(TimeSpan.FromMilliseconds(25));
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(false));
        (await provider.AcquireHandleAsync("redis:obs-infpoll", inflightPoll.Token)).Error.Should().Be(DistributedLockErrors.Canceled);

        // 6. Unexpected error in 2-arg TryAcquireHandleAsync & handle DisposeAsync script throw + renewal 0-return loss
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns<Task<bool>>(_ => Task.FromException<bool>(new InvalidOperationException("redis boom 2arg")));
        await provider.Invoking(p => p.TryAcquireHandleAsync("redis:obs-err2")).Should().ThrowAsync<InvalidOperationException>();

        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(RedisResult.Create((RedisValue)0, ResultType.Integer)));
        var lostZeroHandle = new RedisDistributedLockHandle(_database, "lock:lost0", "owner-val", "redis:obs-lost0", TimeSpan.FromSeconds(5), logger, TimeSpan.FromMilliseconds(15));
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!lostZeroHandle.HandleLostToken.IsCancellationRequested && sw.ElapsedMilliseconds < 1000)
        {
            await Task.Delay(10);
        }

        lostZeroHandle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await lostZeroHandle.DisposeAsync();

        // Jitter-enabled polling retry exercises BackoffJitter=true branch
        var jitterProvider = new RedisDistributedLockProvider(
            _multiplexer,
            logger,
            new RedisLockOptions
            {
                DefaultExpiry = TimeSpan.FromSeconds(5),
                KeepaliveCadence = null,
                RetryInterval = TimeSpan.FromMilliseconds(10),
                MaxRetryInterval = TimeSpan.FromMilliseconds(20),
                BackoffJitter = true
            });
        var jitterCalls = 0;
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ => Task.FromResult(++jitterCalls >= 2));
        var jitterOk = await jitterProvider.TryAcquireHandleAsync("redis:obs-jitter", TimeSpan.FromMilliseconds(200));
        jitterOk.IsSuccess.Should().BeTrue();
        await jitterOk.Value.DisposeAsync();

        // Assertions on logs and metrics
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("redis:obs-ok"));
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("redis:obs-polled"));
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("redis:obs-held"));
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Debug && e.Message.Contains("redis:obs-ok"));
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("redis:obs-lost0"));
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("redis:obs-err2"));

        longMetrics.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("provider") == "redis" && (string?)m.Tags.GetValueOrDefault("status") == "acquired");
        longMetrics.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("provider") == "redis" && (string?)m.Tags.GetValueOrDefault("status") == "already_held");
        longMetrics.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("provider") == "redis" && (string?)m.Tags.GetValueOrDefault("status") == "timeout");
        longMetrics.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("provider") == "redis" && (string?)m.Tags.GetValueOrDefault("status") == "canceled");
        longMetrics.Should().Contain(m => m.Name == "distributed_lock.acquisitions" && (string?)m.Tags.GetValueOrDefault("provider") == "redis" && (string?)m.Tags.GetValueOrDefault("status") == "error");
        longMetrics.Should().Contain(m => m.Name == "distributed_lock.lost" && (string?)m.Tags.GetValueOrDefault("provider") == "redis");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.wait_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "redis");
        doubleMetrics.Should().Contain(m => m.Name == "distributed_lock.hold_duration" && (string?)m.Tags.GetValueOrDefault("provider") == "redis");
    }

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            Entries.Enqueue((logLevel, formatter(state, exception)));
        }
    }
}
