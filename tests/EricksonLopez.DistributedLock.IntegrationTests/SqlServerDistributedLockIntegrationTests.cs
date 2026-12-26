// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.SqlServer;
using FluentAssertions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.MsSql;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

[Trait("Category", "Integration")]
public sealed class SqlServerDistributedLockIntegrationTests : IAsyncLifetime
{
    private readonly MsSqlContainer? _container;

    public SqlServerDistributedLockIntegrationTests()
    {
        if (string.Equals(Environment.GetEnvironmentVariable("ELDL_REQUIRE_DOCKER"), "1", StringComparison.Ordinal))
        {
            _container = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2022-latest").Build();
            return;
        }

        try
        {
            _container = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2022-latest").Build();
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
    public async Task TryAcquireHandleAsync_SessionAndTransaction_EnforceMutualExclusionAndRelease()
    {
        if (_container is null) return;

        var connStr = _container.GetConnectionString();
        var provider = new SqlServerDistributedLockProvider(
            () => new SqlConnection(connStr),
            NullLogger<SqlServerDistributedLockProvider>.Instance);

        const string resource = "mssql:invoice:batch-99";
        var first = await provider.TryAcquireHandleAsync(resource);
        first.IsSuccess.Should().BeTrue();

        await using (first.Value)
        {
            var conflict = await provider.TryAcquireHandleAsync(resource);
            conflict.IsFailure.Should().BeTrue();
            conflict.Error.Code.Should().Be(DistributedLockErrors.LockAlreadyHeld.Code);
        }

        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();

        var txLock = await tx.TryAcquireInTransactionAsync(resource, NullLogger.Instance);
        txLock.IsSuccess.Should().BeTrue();

        var sessionWhileTxHolds = await provider.TryAcquireHandleAsync(resource);
        sessionWhileTxHolds.IsFailure.Should().BeTrue();

        await tx.RollbackAsync();

        var afterRollback = await provider.TryAcquireHandleAsync(resource);
        afterRollback.IsSuccess.Should().BeTrue();
        await afterRollback.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_ConcurrentContenders_PreservesMutualExclusion()
    {
        if (_container is null) return;

        var connStr = _container.GetConnectionString();
        var provider = new SqlServerDistributedLockProvider(
            () => new SqlConnection(connStr),
            NullLogger<SqlServerDistributedLockProvider>.Instance);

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
                var result = await provider.TryAcquireHandleAsync("mssql:stress:hot-key", TimeSpan.FromSeconds(30));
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
