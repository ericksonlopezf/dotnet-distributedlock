// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.Oracle;
using EricksonLopez.Result;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace EricksonLopez.DistributedLock.Oracle.Tests;

[Trait("Category", "EmpiricalChallenge")]
public sealed class OracleTimeoutEmpiricalChallengeTests
{
    private readonly NullLogger<OracleDistributedLockProvider> _logger = NullLogger<OracleDistributedLockProvider>.Instance;

    #region Integer Boundary Fuzzing for TimeoutSeconds

    [Theory]
    [InlineData(0, 30)] // default command timeout 30 > 0 + 15
    [InlineData(1, 30)] // default command timeout 30 > 1 + 15
    [InlineData(15, 30)] // 15 + 15 == 30
    [InlineData(16, 31)] // 16 + 15 == 31
    [InlineData(100, 115)] // 100 + 15 == 115
    [InlineData(int.MaxValue - 16, int.MaxValue - 1)] // 2147483631 + 15 == 2147483646 (no overflow)
    [InlineData(int.MaxValue - 15, 0)] // >= int.MaxValue - 15 safely clamps to 0
    [InlineData(int.MaxValue - 14, 0)] // >= int.MaxValue - 15 safely clamps to 0
    [InlineData(int.MaxValue - 1, 0)] // >= int.MaxValue - 15 safely clamps to 0
    [InlineData(int.MaxValue, 0)] // == int.MaxValue safely clamps to 0
    [InlineData(-1, 0)] // < 0 safely clamps to 0
    [InlineData(-500, 0)] // < 0 safely clamps to 0
    [InlineData(int.MinValue, 0)] // < 0 safely clamps to 0
    public async Task ExecuteRequestLockAsync_DbConnection_TimeoutBoundaryFuzzing_CommandTimeoutCalculatedSafely(
        int timeoutSeconds,
        int expectedCommandTimeout)
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            cmd.Parameters["OutHandle"].Value = "TEST_HANDLE";
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(conn, _logger);

        // Invoke private ExecuteRequestLockAsync via reflection to test exact integer boundaries
        var method = typeof(OracleDistributedLockProvider).GetMethod(
            "ExecuteRequestLockAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance,
            new[] { typeof(IDbConnection), typeof(string), typeof(int), typeof(bool), typeof(CancellationToken) });

        method.Should().NotBeNull("ExecuteRequestLockAsync must exist on OracleDistributedLockProvider");

        var task = (Task<(int status, string lockHandle)>)method!.Invoke(
            provider,
            new object[] { conn, "oracle-fuzz-key", timeoutSeconds, false, CancellationToken.None })!;

        var (status, lockHandle) = await task;

        status.Should().Be(0);
        lockHandle.Should().Be("TEST_HANDLE");
        executedCmd.Should().NotBeNull();
        executedCmd!.CommandTimeout.Should().Be(expectedCommandTimeout,
            $"For timeoutSeconds={timeoutSeconds}, CommandTimeout must be {expectedCommandTimeout} without integer overflow.");
        executedCmd.Parameters["Timeout"].Value.Should().Be(timeoutSeconds);
    }

    [Theory]
    [InlineData(0, 30)]
    [InlineData(1, 30)]
    [InlineData(16, 31)]
    [InlineData(int.MaxValue - 16, int.MaxValue - 1)]
    [InlineData(int.MaxValue - 15, 0)]
    [InlineData(int.MaxValue - 14, 0)]
    [InlineData(int.MaxValue, 0)]
    [InlineData(-1, 0)]
    [InlineData(int.MinValue, 0)]
    public async Task ExecuteRequestLockAsync_SyncConnection_TimeoutBoundaryFuzzing_CommandTimeoutCalculatedSafely(
        int timeoutSeconds,
        int expectedCommandTimeout)
    {
        FakeSyncCommand? executedCmd = null;
        var syncConn = new FakeSyncConnection();
        syncConn.ExecuteNonQueryHandler = cmd =>
        {
            executedCmd = cmd;
            ((IDbDataParameter)cmd.Parameters["OutStatus"]).Value = 0;
            ((IDbDataParameter)cmd.Parameters["OutHandle"]).Value = "SYNC_HANDLE";
            return 1;
        };

        var provider = new OracleDistributedLockProvider(syncConn, _logger);

        var method = typeof(OracleDistributedLockProvider).GetMethod(
            "ExecuteRequestLockAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance,
            new[] { typeof(IDbConnection), typeof(string), typeof(int), typeof(bool), typeof(CancellationToken) });

        method.Should().NotBeNull();

        var task = (Task<(int status, string lockHandle)>)method!.Invoke(
            provider,
            new object[] { syncConn, "sync-fuzz-key", timeoutSeconds, false, CancellationToken.None })!;

        var (status, lockHandle) = await task;

        status.Should().Be(0);
        lockHandle.Should().Be("SYNC_HANDLE");
        executedCmd.Should().NotBeNull();
        executedCmd!.CommandTimeout.Should().Be(expectedCommandTimeout,
            $"For sync path with timeoutSeconds={timeoutSeconds}, CommandTimeout must be {expectedCommandTimeout} without integer overflow.");
    }

    [Theory]
    [InlineData(50, 0, 50)] // custom options CommandTimeoutSeconds = 50 > 0 + 15
    [InlineData(50, 40, 55)] // 40 + 15 == 55 > 50
    [InlineData(50, int.MaxValue - 15, 0)] // >= int.MaxValue - 15 clamps to 0
    [InlineData(50, -5, 0)] // < 0 clamps to 0
    public async Task ExecuteRequestLockAsync_WithCustomCommandTimeoutOption_RespectsOptionsAndClamping(
        int optionsTimeoutSeconds,
        int timeoutSeconds,
        int expectedCommandTimeout)
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            cmd.Parameters["OutHandle"].Value = "TEST_HANDLE";
            return Task.FromResult(1);
        };

        var options = new OracleLockOptions { CommandTimeoutSeconds = optionsTimeoutSeconds };
        var provider = new OracleDistributedLockProvider(conn, _logger, options);

        var method = typeof(OracleDistributedLockProvider).GetMethod(
            "ExecuteRequestLockAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance,
            new[] { typeof(IDbConnection), typeof(string), typeof(int), typeof(bool), typeof(CancellationToken) });

        var task = (Task<(int status, string lockHandle)>)method!.Invoke(
            provider,
            new object[] { conn, "custom-opt-fuzz", timeoutSeconds, false, CancellationToken.None })!;

        await task;

        executedCmd.Should().NotBeNull();
        executedCmd!.CommandTimeout.Should().Be(expectedCommandTimeout);
    }

    #endregion

    #region Public API TimeSpan Boundary Fuzzing

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeSpanZero_SetsCommandTimeout30()
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-zero-to", TimeSpan.Zero);

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.CommandTimeout.Should().Be(30);
        executedCmd.Parameters["Timeout"].Value.Should().Be(0);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeSpanSecondsintMaxValueMinus16_CapsAtMaxWait32767()
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-boundary-sub16", TimeSpan.FromSeconds(int.MaxValue - 16));

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.CommandTimeout.Should().Be(32782);
        executedCmd.Parameters["Timeout"].Value.Should().Be(32767);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeSpanSecondsintMaxValueMinus15_CapsAtMaxWait32767()
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-boundary-sub15", TimeSpan.FromSeconds(int.MaxValue - 15));

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.CommandTimeout.Should().Be(32782);
        executedCmd.Parameters["Timeout"].Value.Should().Be(32767);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeSpanSecondsintMaxValue_CapsAtMaxWait32767()
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-boundary-max", TimeSpan.FromSeconds(int.MaxValue));

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.CommandTimeout.Should().Be(32782);
        executedCmd.Parameters["Timeout"].Value.Should().Be(32767);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeSpanMaxValue_CapsAtMaxWait32767()
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-timespan-max", TimeSpan.MaxValue);

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.CommandTimeout.Should().Be(32782);
        executedCmd.Parameters["Timeout"].Value.Should().Be(32767);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithTimeoutInfiniteTimeSpan_RoutesToAcquireHandleAsyncWithMaxWait32767()
    {
        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-infinite-ts", Timeout.InfiniteTimeSpan);

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.Parameters["Timeout"].Value.Should().Be(32767);
        executedCmd.CommandTimeout.Should().Be(32767 + 15);
        await result.Value.DisposeAsync();
    }

    [Fact]
    public async Task TryAcquireHandleAsync_WithMinusOneMillisecondIsTimeoutInfiniteTimeSpan_RoutesToAcquireHandleAsync()
    {
        // In .NET, Timeout.InfiniteTimeSpan is literally TimeSpan.FromMilliseconds(-1)
        TimeSpan.FromMilliseconds(-1).Should().Be(Timeout.InfiniteTimeSpan);

        FakeDbCommand? executedCmd = null;
        var conn = new FakeDbConnection();
        conn.ExecuteNonQueryAsyncHandler = (cmd, _) =>
        {
            executedCmd = cmd;
            cmd.Parameters["OutStatus"].Value = 0;
            return Task.FromResult(1);
        };

        var provider = new OracleDistributedLockProvider(() => conn, _logger);
        var result = await provider.TryAcquireHandleAsync("res-neg-1ms", TimeSpan.FromMilliseconds(-1));

        result.IsSuccess.Should().BeTrue();
        executedCmd.Should().NotBeNull();
        executedCmd!.Parameters["Timeout"].Value.Should().Be(32767);
        await result.Value.DisposeAsync();
    }

    [Theory]
    [InlineData(-2)]
    [InlineData(-500)]
    [InlineData(-1000)]
    [InlineData(-99999)]
    public async Task TryAcquireHandleAsync_WithNegativeTimeSpanOtherThanInfinite_ThrowsArgumentOutOfRangeException(int negativeMs)
    {
        var provider = new OracleDistributedLockProvider(() => new FakeDbConnection(), _logger);
        var act = () => provider.TryAcquireHandleAsync("res-neg", TimeSpan.FromMilliseconds(negativeMs));

        await act.Should().ThrowAsync<ArgumentOutOfRangeException>()
            .WithParameterName("timeout");
    }

    #endregion
}
