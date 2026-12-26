// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.DistributedLock.Sqlite;
using FluentAssertions;
using Xunit;

namespace EricksonLopez.DistributedLock.Sqlite.Tests;

public sealed class SqliteLockOptionsTests
{
    [Fact]
    public void SqliteLockOptions_DefaultScenario_HasSensibleDefaults()
    {
        var options = new SqliteLockOptions();

        options.CommandTimeoutSeconds.Should().Be(30);
        options.RetryInterval.Should().Be(TimeSpan.FromMilliseconds(50));
        options.BackoffJitter.Should().BeTrue();
        options.LockTtl.Should().Be(TimeSpan.FromSeconds(60));
        options.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(20));
    }

    [Fact]
    public void SqliteLockOptions_DefaultScenario_CanBeCustomized()
    {
        var options = new SqliteLockOptions
        {
            CommandTimeoutSeconds = 45,
            RetryInterval = TimeSpan.FromMilliseconds(100),
            BackoffJitter = false,
            LockTtl = TimeSpan.FromSeconds(90),
            KeepaliveCadence = TimeSpan.FromSeconds(30)
        };

        options.CommandTimeoutSeconds.Should().Be(45);
        options.RetryInterval.Should().Be(TimeSpan.FromMilliseconds(100));
        options.BackoffJitter.Should().BeFalse();
        options.LockTtl.Should().Be(TimeSpan.FromSeconds(90));
        options.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(30));
    }
}
