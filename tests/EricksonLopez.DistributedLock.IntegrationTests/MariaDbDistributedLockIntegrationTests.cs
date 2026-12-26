// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.MariaDb;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

[Trait("Category", "Integration")]
public sealed class MariaDbDistributedLockIntegrationTests : IAsyncLifetime
{
    private readonly IContainer? _container;
    private string _connectionString = string.Empty;

    public MariaDbDistributedLockIntegrationTests()
    {
        try
        {
            _container = new ContainerBuilder("mariadb:10.11")
                .WithEnvironment("MARIADB_ROOT_PASSWORD", "mariadb")
                .WithEnvironment("MARIADB_DATABASE", "distlock_db")
                .WithPortBinding(3306, true)
                .WithWaitStrategy(Wait.ForUnixContainer().UntilInternalTcpPortIsAvailable(3306))
                .Build();
        }
        catch (ArgumentException) when (!string.Equals(Environment.GetEnvironmentVariable("ELDL_REQUIRE_DOCKER"), "1", StringComparison.Ordinal))
        {
            _container = null;
        }
    }

    public async Task InitializeAsync()
    {
        if (_container is null)
        {
            return;
        }

        await _container.StartAsync();
        _connectionString = $"Server={_container.Hostname};Port={_container.GetMappedPublicPort(3306)};Database=distlock_db;Uid=root;Pwd=mariadb;";

        for (var attempt = 0; attempt < 40; attempt++)
        {
            try
            {
                await using var conn = new MySqlConnection(_connectionString);
                await conn.OpenAsync();
                return;
            }
            catch (MySqlException)
            {
                await Task.Delay(500);
            }
        }

        throw new TimeoutException("MariaDB container did not accept connections within timeout.");
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    [Fact]
    public async Task AcquireAllAsync_IsolatedFactoryConnections_HoldsMultipleSimultaneousLocksSafely()
    {
        if (_container is null) return;

        var factoryProvider = new MariaDbDistributedLockProvider(
            () => new MySqlConnection(_connectionString),
            NullLogger<MariaDbDistributedLockProvider>.Instance);

        var allResult = await factoryProvider.AcquireAllAsync(
            ["mariadb:multi:a", "mariadb:multi:b", "mariadb:multi:c"],
            TimeSpan.FromSeconds(10));

        allResult.IsSuccess.Should().BeTrue();
        await using (allResult.Value)
        {
            var conflictA = await factoryProvider.TryAcquireHandleAsync("mariadb:multi:a");
            var conflictC = await factoryProvider.TryAcquireHandleAsync("mariadb:multi:c");
            conflictA.IsFailure.Should().BeTrue();
            conflictC.IsFailure.Should().BeTrue();
        }

        await using var sharedConn = new MySqlConnection(_connectionString);
        await sharedConn.OpenAsync();
        var sharedProvider = new MariaDbDistributedLockProvider(sharedConn, NullLogger<MariaDbDistributedLockProvider>.Instance);

        var firstShared = await sharedProvider.TryAcquireHandleAsync("mariadb:shared:1");
        firstShared.IsSuccess.Should().BeTrue();

        Func<Task> secondOnSameConn = () => sharedProvider.TryAcquireHandleAsync("mariadb:shared:2");
        await secondOnSameConn.Should().ThrowAsync<InvalidOperationException>();

        await firstShared.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_ConcurrentContenders_PreservesMutualExclusion()
    {
        if (_container is null) return;

        var provider = new MariaDbDistributedLockProvider(
            () => new MySqlConnection(_connectionString),
            NullLogger<MariaDbDistributedLockProvider>.Instance);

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
                var result = await provider.TryAcquireHandleAsync("mariadb:stress:hot-key", TimeSpan.FromSeconds(30));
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
