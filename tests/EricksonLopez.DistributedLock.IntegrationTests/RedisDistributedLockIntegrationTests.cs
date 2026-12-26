// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Redis;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using Testcontainers.Redis;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

[Trait("Category", "Integration")]
public sealed class RedisDistributedLockIntegrationTests : IAsyncLifetime
{
    private readonly RedisContainer? _container;
    private IConnectionMultiplexer? _multiplexer;

    public RedisDistributedLockIntegrationTests()
    {
        if (string.Equals(Environment.GetEnvironmentVariable("ELDL_REQUIRE_DOCKER"), "1", StringComparison.Ordinal))
        {
            _container = new RedisBuilder("redis:7-alpine").Build();
            return;
        }

        try
        {
            _container = new RedisBuilder("redis:7-alpine").Build();
        }
        catch (ArgumentException)
        {
            _container = null;
        }
    }

    public async Task InitializeAsync()
    {
        if (_container is not null)
        {
            await _container.StartAsync();
            _multiplexer = await ConnectionMultiplexer.ConnectAsync(_container.GetConnectionString());
        }
    }

    public async Task DisposeAsync()
    {
        if (_multiplexer is not null)
        {
            await _multiplexer.DisposeAsync();
        }

        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    [Fact]
    public async Task TryAcquireHandleAsync_SingleNodeContention_EnforcesMutualExclusionAndReleases()
    {
        if (_multiplexer is null) return;

        var provider = new RedisDistributedLockProvider(
            _multiplexer,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                DefaultExpiry = TimeSpan.FromSeconds(15),
                KeepaliveCadence = TimeSpan.FromSeconds(4)
            });

        const string resource = "redis:single-node:order-42";

        var first = await provider.TryAcquireHandleAsync(resource);
        first.IsSuccess.Should().BeTrue();
        first.Value.ResourceId.Should().Be(resource);
        first.Value.LockId.Should().NotBe(0);

        await using (first.Value)
        {
            var conflict = await provider.TryAcquireHandleAsync(resource);
            conflict.IsFailure.Should().BeTrue();
            conflict.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
        }

        var second = await provider.TryAcquireHandleAsync(resource);
        second.IsSuccess.Should().BeTrue();
        await second.Value.DisposeAsync();
    }

    [Fact]
    public async Task KeepaliveHeartbeat_KeyDeletedExternally_CancelsHandleLostToken()
    {
        if (_multiplexer is null) return;

        var options = new RedisLockOptions
        {
            KeyPrefix = "test-lock:",
            DefaultExpiry = TimeSpan.FromSeconds(5),
            KeepaliveCadence = TimeSpan.FromMilliseconds(100)
        };

        var provider = new RedisDistributedLockProvider(
            _multiplexer,
            NullLogger<RedisDistributedLockProvider>.Instance,
            options);

        const string resource = "redis:external-evict";
        var acquired = await provider.TryAcquireHandleAsync(resource);
        acquired.IsSuccess.Should().BeTrue();

        var handle = acquired.Value;
        handle.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        // Simulate external TTL eviction or failover loss by deleting the Redis key directly
        var db = _multiplexer.GetDatabase();
        await db.KeyDeleteAsync($"{options.KeyPrefix}{resource}");

        for (var i = 0; i < 30; i++)
        {
            if (handle.HandleLostToken.IsCancellationRequested)
            {
                break;
            }

            await Task.Delay(50);
        }

        handle.HandleLostToken.IsCancellationRequested.Should().BeTrue();
        await handle.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_ConcurrentContenders_PreservesMutualExclusion()
    {
        if (_multiplexer is null) return;

        var provider = new RedisDistributedLockProvider(
            _multiplexer,
            NullLogger<RedisDistributedLockProvider>.Instance,
            new RedisLockOptions
            {
                DefaultExpiry = TimeSpan.FromSeconds(10),
                KeepaliveCadence = TimeSpan.FromSeconds(3),
                RetryInterval = TimeSpan.FromMilliseconds(15)
            });

        var concurrency = Math.Max(16, Environment.ProcessorCount * 4);
        var activeOwners = 0;
        var maxActiveOwners = 0;
        var acquiredCount = 0;
        var barrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var tasks = new List<Task>(concurrency);
        for (var i = 0; i < concurrency; i++)
        {
            tasks.Add(Task.Run(async () =>
            {
                await barrier.Task;
                var result = await provider.TryAcquireHandleAsync("redis:stress:hot-key", TimeSpan.FromSeconds(20));
                if (result.IsSuccess)
                {
                    await using (result.Value)
                    {
                        var current = Interlocked.Increment(ref activeOwners);
                        Interlocked.Exchange(ref maxActiveOwners, Math.Max(Volatile.Read(ref maxActiveOwners), current));
                        Interlocked.Increment(ref acquiredCount);
                        await Task.Delay(10);
                        Interlocked.Decrement(ref activeOwners);
                    }
                }
            }));
        }

        barrier.SetResult();
        await Task.WhenAll(tasks);

        maxActiveOwners.Should().Be(1);
        acquiredCount.Should().Be(concurrency);
    }
}
