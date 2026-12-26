// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using FluentAssertions;
using Xunit;

namespace EricksonLopez.DistributedLock.PostgreSql.Tests;

public sealed class PostgresAdvisoryTransactionLockTests
{
    [Fact]
    public async Task TryAcquireAsync_DefaultScenario_ExecutesParameterizedXactLockOnSameConnectionAndTransaction()
    {
        using var conn = new FakeDbConnection
        {
            ExecuteScalarAsyncHandler = (_, _) => Task.FromResult<object?>(true)
        };
        using var tx = new FakeDbTransaction(conn);

        var result = await PostgresAdvisoryTransactionLock.TryAcquireAsync(conn, tx, "sequence:order:company-1");

        result.IsSuccess.Should().BeTrue();
        result.Value.Should().BeTrue();
        conn.CommandsCreated.Should().ContainSingle(c => c.CommandText.Contains("pg_try_advisory_xact_lock(@LockId)", StringComparison.Ordinal));
    }

    [Fact]
    public async Task TryAcquireAsync_MismatchedConnectionAndTransaction_ThrowsInvalidOperationException()
    {
        using var conn1 = new FakeDbConnection();
        using var conn2 = new FakeDbConnection();
        using var txFromConn2 = new FakeDbTransaction(conn2);

        var act = async () => await PostgresAdvisoryTransactionLock.TryAcquireAsync(conn1, txFromConn2, "resource-key");

        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public void ComputeLockKey_MatchesSessionProviderSha256Exactly_AndPreservesSignificantWhitespace()
    {
        var k1 = PostgresAdvisoryTransactionLock.ComputeLockKey("tenant:1:order-seq");
        var k2 = PostgresAdvisoryTransactionLock.ComputeLockKey("  tenant:1:order-seq  ");
        var k3 = PostgresAdvisoryTransactionLock.ComputeLockKey("tenant:2:order-seq");

        k1.Should().Be(EricksonLopez.DistributedLock.Abstractions.DistributedLockExtensions.ComputeDeterministicLockId("tenant:1:order-seq"));
        k2.Should().Be(EricksonLopez.DistributedLock.Abstractions.DistributedLockExtensions.ComputeDeterministicLockId("  tenant:1:order-seq  "));
        k1.Should().NotBe(k2);
        k1.Should().NotBe(k3);
    }
}
