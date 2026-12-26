// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.MySql;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using Testcontainers.MySql;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

[Trait("Category", "Integration")]
public sealed class MySqlDistributedLockIntegrationTests : IAsyncLifetime
{
    private readonly MySqlContainer? _container;

    public MySqlDistributedLockIntegrationTests()
    {
        if (string.Equals(Environment.GetEnvironmentVariable("ELDL_REQUIRE_DOCKER"), "1", StringComparison.Ordinal))
        {
            _container = new MySqlBuilder("mysql:8.0").Build();
            return;
        }

        try
        {
            _container = new MySqlBuilder("mysql:8.0").Build();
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
        }
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    [Fact]
    public async Task TryAcquireInTransactionAsync_PostCommitDispose_ReleasesSessionLockCleanly()
    {
        if (_container is null) return;

        var connStr = _container.GetConnectionString();
        var provider = new MySqlDistributedLockProvider(
            () => new MySqlConnection(connStr),
            NullLogger<MySqlDistributedLockProvider>.Instance);

        const string resource = "mysql:post-commit:order-77";

        await using var conn = new MySqlConnection(connStr);
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();

        var txLock = await tx.TryAcquireInTransactionAsync(resource, NullLogger.Instance);
        txLock.IsSuccess.Should().BeTrue();

        await tx.CommitAsync();

        // MySQL GET_LOCK is session-scoped; DisposeAsync must release it even after tx.CommitAsync()
        var stillHeldBeforeDispose = await provider.TryAcquireHandleAsync(resource);
        stillHeldBeforeDispose.IsFailure.Should().BeTrue();

        await txLock.Value.DisposeAsync();

        var reacquiredAfterDispose = await provider.TryAcquireHandleAsync(resource);
        reacquiredAfterDispose.IsSuccess.Should().BeTrue();
        await reacquiredAfterDispose.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_ConcurrentContenders_PreservesMutualExclusion()
    {
        if (_container is null) return;

        var connStr = _container.GetConnectionString();
        var provider = new MySqlDistributedLockProvider(
            () => new MySqlConnection(connStr),
            NullLogger<MySqlDistributedLockProvider>.Instance);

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
                var result = await provider.TryAcquireHandleAsync("mysql:stress:hot-key", TimeSpan.FromSeconds(30));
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
