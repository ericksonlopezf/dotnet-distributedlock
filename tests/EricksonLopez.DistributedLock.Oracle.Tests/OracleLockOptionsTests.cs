// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.DistributedLock.Oracle;
using FluentAssertions;
using Xunit;

namespace EricksonLopez.DistributedLock.Oracle.Tests;

public sealed class OracleLockOptionsTests
{
    [Fact]
    public void OracleLockOptions_DefaultScenario_HasSensibleDefaults()
    {
        var options = new OracleLockOptions();

        options.CommandTimeoutSeconds.Should().Be(30);
        options.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public void OracleLockOptions_DefaultScenario_CanBeCustomized()
    {
        var options = new OracleLockOptions
        {
            CommandTimeoutSeconds = 45,
            KeepaliveCadence = TimeSpan.FromSeconds(20)
        };

        options.CommandTimeoutSeconds.Should().Be(45);
        options.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(20));
    }
}
