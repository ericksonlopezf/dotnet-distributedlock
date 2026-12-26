// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.PostgreSql;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

[Trait("Category", "Integration")]
public sealed class PostgresDistributedLockIntegrationTests : IClassFixture<PostgresContainerFixture>
{
    private readonly PostgreSqlContainer? _container;

    public PostgresDistributedLockIntegrationTests(PostgresContainerFixture fixture)
    {
        _container = fixture.Container;
    }

    private string ConnectionString => _container?.GetConnectionString() ?? string.Empty;

    [Fact]
    public async Task TryAcquireAsync_SingleNode_AcquiresAndReleasesDeterministically()
    {
        if (_container is null) return;
        var provider = new PostgresDistributedLockProvider(
            () => new NpgsqlConnection(ConnectionString),
            NullLogger<PostgresDistributedLockProvider>.Instance);

        const string resource = "job:invoices:batch-1";

        var lockResult = await provider.TryAcquireAsync(resource);
        lockResult.IsSuccess.Should().BeTrue();

        await using (lockResult.Value)
        {
            // Lock is held
            var secondaryAttempt = await provider.TryAcquireAsync(resource);
            secondaryAttempt.IsFailure.Should().BeTrue();
            secondaryAttempt.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
        }

        // After disposal, lock is available again
        var reacquireResult = await provider.TryAcquireAsync(resource);
        reacquireResult.IsSuccess.Should().BeTrue();
        await reacquireResult.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireAsync_ConcurrentContention_EnforcesMutualExclusion()
    {
        if (_container is null) return;
        var provider1 = new PostgresDistributedLockProvider(
            () => new NpgsqlConnection(ConnectionString),
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var provider2 = new PostgresDistributedLockProvider(
            () => new NpgsqlConnection(ConnectionString),
            NullLogger<PostgresDistributedLockProvider>.Instance);

        const string resource = "critical:reconciliation";

        var lock1 = await provider1.TryAcquireAsync(resource);
        lock1.IsSuccess.Should().BeTrue();

        var lock2 = await provider2.TryAcquireAsync(resource);
        lock2.IsFailure.Should().BeTrue();
        lock2.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);

        await lock1.Value.DisposeAsync();

        // Provider 2 can now acquire
        var lock2Retry = await provider2.TryAcquireAsync(resource);
        lock2Retry.IsSuccess.Should().BeTrue();
        await lock2Retry.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireAsync_WithTimeout_WaitsAndSucceedsOnceReleased()
    {
        if (_container is null) return;
        var provider1 = new PostgresDistributedLockProvider(
            () => new NpgsqlConnection(ConnectionString),
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var provider2 = new PostgresDistributedLockProvider(
            () => new NpgsqlConnection(ConnectionString),
            NullLogger<PostgresDistributedLockProvider>.Instance,
            new PostgresLockOptions
            {
                InitialPollingInterval = TimeSpan.FromMilliseconds(20),
                MaxPollingInterval = TimeSpan.FromMilliseconds(50),
                JitterRatio = 0.2
            });

        const string resource = "job:materialized-view:refresh";

        var lock1 = await provider1.TryAcquireAsync(resource);
        lock1.IsSuccess.Should().BeTrue();

        // Launch delayed release in background
        _ = Task.Run(async () =>
        {
            await Task.Delay(200);
            await lock1.Value.DisposeAsync();
        });

        // Provider 2 polls with timeout
        var lock2 = await provider2.TryAcquireAsync(resource, TimeSpan.FromSeconds(5));
        lock2.IsSuccess.Should().BeTrue();

        await lock2.Value.DisposeAsync();
    }

    [Fact]
    public async Task AcquireAsync_Blocking_AcquiresWhenReleased()
    {
        if (_container is null) return;
        var provider1 = new PostgresDistributedLockProvider(
            () => new NpgsqlConnection(ConnectionString),
            NullLogger<PostgresDistributedLockProvider>.Instance);

        var provider2 = new PostgresDistributedLockProvider(
            () => new NpgsqlConnection(ConnectionString),
            NullLogger<PostgresDistributedLockProvider>.Instance);

        const string resource = "job:exclusive:billing-cycle";

        var lock1 = await provider1.TryAcquireAsync(resource);
        lock1.IsSuccess.Should().BeTrue();

        // Release after 300 ms
        _ = Task.Run(async () =>
        {
            await Task.Delay(300);
            await lock1.Value.DisposeAsync();
        });

        var lock2 = await provider2.AcquireAsync(resource);
        lock2.IsSuccess.Should().BeTrue();

        await lock2.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_SessionLock_ReturnsStronglyTypedHandle()
    {
        if (_container is null) return;
        var provider = new PostgresDistributedLockProvider(
            () => new NpgsqlConnection(ConnectionString),
            NullLogger<PostgresDistributedLockProvider>.Instance,
            new PostgresLockOptions
            {
                KeepaliveCadence = TimeSpan.FromMilliseconds(150)
            });

        const string resource = "workers:health-check";

        var handleResult = await provider.TryAcquireHandleAsync(resource);
        handleResult.IsSuccess.Should().BeTrue();

        var handle = handleResult.Value;
        handle.ResourceId.Should().Be(resource);
        handle.LockId.Should().NotBe(0);
        handle.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        // Wait for multiple keepalive ticks
        await Task.Delay(400);
        handle.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        await handle.DisposeAsync();
    }

    [Fact]
    public async Task KeepaliveHeartbeat_WhenConnectionSevered_CancelsHandleLostToken()
    {
        if (_container is null) return;
        NpgsqlConnection? activeConnection = null;

        var provider = new PostgresDistributedLockProvider(
            () =>
            {
                activeConnection = new NpgsqlConnection(ConnectionString);
                return activeConnection;
            },
            NullLogger<PostgresDistributedLockProvider>.Instance,
            new PostgresLockOptions
            {
                KeepaliveCadence = TimeSpan.FromMilliseconds(100)
            });

        const string resource = "network:sever-test";

        var handleResult = await provider.TryAcquireHandleAsync(resource);
        handleResult.IsSuccess.Should().BeTrue();

        var handle = handleResult.Value;
        handle.HandleLostToken.IsCancellationRequested.Should().BeFalse();

        // Sever the underlying connection
        await activeConnection!.CloseAsync();

        // Wait for keepalive heartbeat to detect dropped connection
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
    public async Task TransactionScopedLock_DefaultScenario_ReleasesAutomaticallyOnRollback()
    {
        if (_container is null) return;
        await using var connection1 = new NpgsqlConnection(ConnectionString);
        await connection1.OpenAsync();
        await using var transaction1 = await connection1.BeginTransactionAsync();

        await using var connection2 = new NpgsqlConnection(ConnectionString);
        await connection2.OpenAsync();
        await using var transaction2 = await connection2.BeginTransactionAsync();

        const string resource = "tx:account:transfer-funds";

        var lock1 = await transaction1.TryAcquireInTransactionAsync(resource, NullLogger.Instance);
        lock1.IsSuccess.Should().BeTrue();

        var lock2 = await transaction2.TryAcquireInTransactionAsync(resource, NullLogger.Instance);
        lock2.IsFailure.Should().BeTrue();
        lock2.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);

        // Roll back transaction 1
        await transaction1.RollbackAsync();

        // Now transaction 2 can acquire
        var lock2Retry = await transaction2.TryAcquireInTransactionAsync(resource, NullLogger.Instance);
        lock2Retry.IsSuccess.Should().BeTrue();

        await transaction2.CommitAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_ConcurrentContenders_PreservesMutualExclusion()
    {
        if (_container is null) return;

        var provider = new PostgresDistributedLockProvider(
            () => new NpgsqlConnection(ConnectionString),
            NullLogger<PostgresDistributedLockProvider>.Instance);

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
                var result = await provider.TryAcquireHandleAsync("pg:stress:hot-key", TimeSpan.FromSeconds(30));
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

    [Fact]
    public async Task PostgresAdvisoryTransactionLock_BehindPgBouncerTransactionPool_PreservesMutualExclusion()
    {
        if (_container is null) return;

        await using INetwork network = new NetworkBuilder().Build();
        await network.CreateAsync();

        await using PostgreSqlContainer pg = new PostgreSqlBuilder("postgres:17-alpine")
            .WithNetwork(network)
            .WithNetworkAliases("pg-backend")
            .WithDatabase("distlock_db")
            .WithUsername("postgres")
            .WithPassword("postgres")
            .Build();
        await pg.StartAsync();

        await using IContainer pgbouncer = new ContainerBuilder("edoburu/pgbouncer:v1.23.1-p3")
            .WithNetwork(network)
            .WithPortBinding(5432, true)
            .WithEnvironment("DB_HOST", "pg-backend")
            .WithEnvironment("DB_PORT", "5432")
            .WithEnvironment("DB_USER", "postgres")
            .WithEnvironment("DB_PASSWORD", "postgres")
            .WithEnvironment("DB_NAME", "distlock_db")
            .WithEnvironment("POOL_MODE", "transaction")
            .WithEnvironment("AUTH_TYPE", "scram-sha-256")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilInternalTcpPortIsAvailable(5432))
            .Build();
        await pgbouncer.StartAsync();

        var pgbouncerConnStr = $"Host={pgbouncer.Hostname};Port={pgbouncer.GetMappedPublicPort(5432)};Database=distlock_db;Username=postgres;Password=postgres;Pooling=false;";

        await using var conn1 = new NpgsqlConnection(pgbouncerConnStr);
        await conn1.OpenAsync();
        await using var tx1 = await conn1.BeginTransactionAsync();

        await using var conn2 = new NpgsqlConnection(pgbouncerConnStr);
        await conn2.OpenAsync();
        await using var tx2 = await conn2.BeginTransactionAsync();

        const string resource = "pgbouncer:tx-pool:invoice-1";
        var res1 = await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(tx1, resource);
        res1.IsSuccess.Should().BeTrue();

        var res2 = await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(tx2, resource);
        res2.IsFailure.Should().BeTrue();
        res2.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);

        await tx1.CommitAsync();

        var res2AfterCommit = await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(tx2, resource);
        res2AfterCommit.IsSuccess.Should().BeTrue();
        await tx2.CommitAsync();
    }
}
