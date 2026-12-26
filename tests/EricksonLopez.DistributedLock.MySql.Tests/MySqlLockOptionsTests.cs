// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.DistributedLock.MySql;
using FluentAssertions;
using Xunit;

namespace EricksonLopez.DistributedLock.MySql.Tests;

public sealed class MySqlLockOptionsTests
{
    [Fact]
    public void MySqlLockOptions_DefaultScenario_HasSensibleDefaults()
    {
        var options = new MySqlLockOptions();

        options.CommandTimeoutSeconds.Should().Be(30);
        options.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(10));
        options.ScopeToDatabase.Should().BeFalse();
        options.DatabaseScope.Should().BeNull();
        options.MaxAcquisitionTimeoutSeconds.Should().Be(300);
    }

    [Fact]
    public void MySqlLockOptions_DefaultScenario_CanBeCustomized()
    {
        var options = new MySqlLockOptions
        {
            CommandTimeoutSeconds = 45,
            KeepaliveCadence = TimeSpan.FromSeconds(25),
            ScopeToDatabase = true,
            DatabaseScope = "tenant_db",
            MaxAcquisitionTimeoutSeconds = 60
        };

        options.CommandTimeoutSeconds.Should().Be(45);
        options.KeepaliveCadence.Should().Be(TimeSpan.FromSeconds(25));
        options.ScopeToDatabase.Should().BeTrue();
        options.DatabaseScope.Should().Be("tenant_db");
        options.MaxAcquisitionTimeoutSeconds.Should().Be(60);
    }
}
