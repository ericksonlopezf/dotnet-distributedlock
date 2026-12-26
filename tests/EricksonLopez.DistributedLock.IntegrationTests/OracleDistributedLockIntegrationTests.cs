// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Oracle;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Oracle.ManagedDataAccess.Client;
using Testcontainers.Oracle;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

[Trait("Category", "Integration")]
public sealed class OracleDistributedLockIntegrationTests : IClassFixture<OracleContainerFixture>
{
    private readonly OracleContainer? _container;

    public OracleDistributedLockIntegrationTests(OracleContainerFixture fixture)
    {
        _container = fixture.Container;
    }

    [Fact]
    public async Task TryAcquireHandleAsync_TransactionScope_DoesNotImplicitlyCommitCallerTransaction()
    {
        if (_container is null) return;

        var connStr = _container.GetConnectionString();
        await using var setupConn = new OracleConnection(connStr);
        await setupConn.OpenAsync();
        await using (var ddl = setupConn.CreateCommand())
        {
            ddl.CommandText = "BEGIN EXECUTE IMMEDIATE 'CREATE TABLE distlock_tx_probe (id NUMBER PRIMARY KEY)'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -955 THEN RAISE; END IF; END;";
            await ddl.ExecuteNonQueryAsync();
        }

        await using var txConn = new OracleConnection(connStr);
        await txConn.OpenAsync();
        await using var tx = await txConn.BeginTransactionAsync();

        await using (var insertCmd = txConn.CreateCommand())
        {
            insertCmd.Transaction = (OracleTransaction)tx;
            insertCmd.CommandText = "INSERT INTO distlock_tx_probe (id) VALUES (9001)";
            await insertCmd.ExecuteNonQueryAsync();
        }

        var txProvider = new OracleDistributedLockProvider(tx, NullLogger<OracleDistributedLockProvider>.Instance);
        var lockResult = await txProvider.TryAcquireHandleAsync("oracle:autonomous:tx-test");
        lockResult.IsSuccess.Should().BeTrue();

        // Rollback must roll back row 9001 — proving ALLOCATE_UNIQUE_AUTONOMOUS did NOT commit caller tx
        await tx.RollbackAsync();

        await using var verifyCmd = setupConn.CreateCommand();
        verifyCmd.CommandText = "SELECT COUNT(*) FROM distlock_tx_probe WHERE id = 9001";
        var count = Convert.ToInt32(await verifyCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        count.Should().Be(0);
    }

    [Fact]
    public async Task TryAcquireHandleAsync_ConcurrentContenders_PreservesMutualExclusion()
    {
        if (_container is null) return;

        var connStr = _container.GetConnectionString();
        var provider = new OracleDistributedLockProvider(
            () => new OracleConnection(connStr),
            NullLogger<OracleDistributedLockProvider>.Instance);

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
                var result = await provider.TryAcquireHandleAsync("oracle:stress:hot-key", TimeSpan.FromSeconds(45));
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
