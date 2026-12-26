// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.DistributedLock.SqlServer;
using FluentAssertions;
using Xunit;

namespace EricksonLopez.DistributedLock.SqlServer.Tests;

public sealed class SqlServerLockOptionsTests
{
    [Fact]
    public void SqlServerLockOptions_DefaultScenario_HasSensibleDefaults()
    {
        var options = new SqlServerLockOptions();

        options.CommandTimeoutSeconds.Should().Be(30);
        options.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(10));
        options.NormalizeCase.Should().BeFalse();
    }

    [Fact]
    public void SqlServerLockOptions_DefaultScenario_CanBeCustomized()
    {
        var options = new SqlServerLockOptions
        {
            CommandTimeoutSeconds = 60,
            KeepaliveCadence = TimeSpan.FromSeconds(20),
            NormalizeCase = true
        };

        options.CommandTimeoutSeconds.Should().Be(60);
        options.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(20));
        options.NormalizeCase.Should().BeTrue();
    }
}
