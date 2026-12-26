// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.DistributedLock.MariaDb;
using FluentAssertions;
using Xunit;

namespace EricksonLopez.DistributedLock.MariaDb.Tests;

public sealed class MariaDbLockOptionsTests
{
    [Fact]
    public void MariaDbLockOptions_DefaultScenario_HasSensibleDefaults()
    {
        var options = new MariaDbLockOptions();

        options.CommandTimeoutSeconds.Should().Be(30);
        options.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(10));
        options.ScopeToDatabase.Should().BeFalse();
        options.DatabaseScope.Should().BeNull();
        options.MaxAcquisitionTimeoutSeconds.Should().Be(300);
    }

    [Fact]
    public void MariaDbLockOptions_DefaultScenario_CanBeCustomized()
    {
        var options = new MariaDbLockOptions
        {
            CommandTimeoutSeconds = 45,
            KeepaliveCadence = TimeSpan.FromSeconds(20),
            ScopeToDatabase = true,
            DatabaseScope = "tenant_db",
            MaxAcquisitionTimeoutSeconds = 60
        };

        options.CommandTimeoutSeconds.Should().Be(45);
        options.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(20));
        options.ScopeToDatabase.Should().BeTrue();
        options.DatabaseScope.Should().Be("tenant_db");
        options.MaxAcquisitionTimeoutSeconds.Should().Be(60);
    }
}
