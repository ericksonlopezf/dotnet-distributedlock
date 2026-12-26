// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Reflection;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Oracle;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace EricksonLopez.DistributedLock.Oracle.Tests;

[Trait("Category", "EmpiricalChallenge")]
public sealed class OracleReleaseEmpiricalChallengeTests
{
    [Fact]
    public async Task DL014DisposeAsync_BindsResultOutParameter_WithInt32DbType()
    {
        var conn = new FakeDbConnection();
        FakeDbCommand? capturedCmd = null;

        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            capturedCmd = cmd;
            if (cmd.Parameters.Contains("Result"))
            {
                cmd.Parameters["Result"].Value = 0;
            }
            return Task.FromResult(1);
        };

        var handle = new OracleDistributedLockHandle(
            conn,
            "ora-handle-params",
            "res-params",
            NullLogger.Instance);

        await handle.DisposeAsync();

        capturedCmd.Should().NotBeNull();
        capturedCmd!.Parameters.Contains("Result").Should().BeTrue("Oracle DBMS_LOCK.RELEASE requires :Result parameter");
        var resultParam = capturedCmd.Parameters["Result"];
        resultParam.Direction.Should().Be(ParameterDirection.Output);
        resultParam.DbType.Should().Be(DbType.Int32);
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Theory]
    [InlineData(0)]  // Success
    [InlineData(3)]  // Parameter Error
    [InlineData(4)]  // Does Not Own Lock / Already Released
    [InlineData(5)]  // Illegal Lock Handle
    [InlineData(-1)] // Negative unexpected code
    [InlineData(99)] // Arbitrary unknown code
    public async Task DL014DisposeAsync_WhenResultIsCode_CompletesSafelyAndDisposesConnection(int returnCode)
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            if (cmd.Parameters.Contains("Result"))
            {
                cmd.Parameters["Result"].Value = returnCode;
            }
            return Task.FromResult(1);
        };

        var handle = new OracleDistributedLockHandle(
            conn,
            $"ora-handle-{returnCode}",
            $"res-{returnCode}",
            NullLogger.Instance);

        var act = () => handle.DisposeAsync().AsTask();
        await act.Should().NotThrowAsync();

        conn.DisposeAsyncCallCount.Should().Be(1, "Connection must always be disposed after release attempt");
    }

    [Fact]
    public async Task DL014DisposeAsync_WhenResultIsDBNull_SafelyDefaultsToZero()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            if (cmd.Parameters.Contains("Result"))
            {
                cmd.Parameters["Result"].Value = DBNull.Value;
            }
            return Task.FromResult(1);
        };

        var handle = new OracleDistributedLockHandle(
            conn,
            "ora-handle-dbnull",
            "res-dbnull",
            NullLogger.Instance);

        var act = () => handle.DisposeAsync().AsTask();
        await act.Should().NotThrowAsync();
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task DL014DisposeAsync_WhenResultIsNull_SafelyDefaultsToZero()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            if (cmd.Parameters.Contains("Result"))
            {
                cmd.Parameters["Result"].Value = null;
            }
            return Task.FromResult(1);
        };

        var handle = new OracleDistributedLockHandle(
            conn,
            "ora-handle-null",
            "res-null",
            NullLogger.Instance);

        var act = () => handle.DisposeAsync().AsTask();
        await act.Should().NotThrowAsync();
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task DL014DisposeAsync_WhenExecuteThrowsException_SwallowedGracefullyAndConnectionDisposed()
    {
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (_, _) => throw new InvalidOperationException("ORA-03113: end-of-file on communication channel");

        var handle = new OracleDistributedLockHandle(
            conn,
            "ora-handle-ex",
            "res-ex",
            NullLogger.Instance);

        var act = () => handle.DisposeAsync().AsTask();
        await act.Should().NotThrowAsync("DisposeAsync must never throw on teardown network errors");
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task DL014DisposeAsync_Idempotent_SecondCallDoesNotExecuteReleaseAgain()
    {
        var conn = new FakeDbConnection();
        int executionCount = 0;

        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executionCount++;
            if (cmd.Parameters.Contains("Result"))
            {
                cmd.Parameters["Result"].Value = 0;
            }
            return Task.FromResult(1);
        };

        var handle = new OracleDistributedLockHandle(
            conn,
            "ora-handle-idempotent",
            "res-idempotent",
            NullLogger.Instance);

        await handle.DisposeAsync();
        executionCount.Should().Be(1);
        conn.DisposeAsyncCallCount.Should().Be(1);

        // Second dispose
        await handle.DisposeAsync();
        executionCount.Should().Be(1, "Release statement must not be executed a second time");
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public async Task DL014DisposeAsync_WhenConnectionClosed_SkipsCommandExecution()
    {
        var conn = new FakeDbConnection();
        conn.SetState(ConnectionState.Closed);
        bool commandCreated = false;

        conn.ExecuteNonQueryAsyncHandler = (_, _) =>
        {
            commandCreated = true;
            return Task.FromResult(1);
        };

        var handle = new OracleDistributedLockHandle(
            conn,
            "ora-handle-closed-test",
            "res-closed-test",
            NullLogger.Instance);

        await handle.DisposeAsync();
        commandCreated.Should().BeFalse("DBMS_LOCK.RELEASE should not be sent on a closed connection");
        conn.DisposeAsyncCallCount.Should().Be(1);
    }

    [Fact]
    public void DL014_DeadKeepaliveReflectionMethod_DoesNotExistOnOracleDistributedLockHandle()
    {
        var method = typeof(OracleDistributedLockHandle).GetMethod(
            "ExecuteKeepalive",
            BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static);

        method.Should().BeNull("Obsolete ExecuteKeepalive(object? state) method was removed in favor of modern PeriodicTimer asynchronous loops");
    }
}
