// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using Testcontainers.PostgreSql;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

public sealed class PostgresContainerFixture : IAsyncLifetime
{
    public PostgreSqlContainer? Container { get; }

    public PostgresContainerFixture()
    {
        if (string.Equals(Environment.GetEnvironmentVariable("ELDL_REQUIRE_DOCKER"), "1", StringComparison.Ordinal))
        {
            Container = new PostgreSqlBuilder("postgres:17-alpine")
                .WithDatabase("distlock_db")
                .WithUsername("postgres")
                .WithPassword("postgres")
                .Build();
            return;
        }

        try
        {
            Container = new PostgreSqlBuilder("postgres:17-alpine")
                .WithDatabase("distlock_db")
                .WithUsername("postgres")
                .WithPassword("postgres")
                .Build();
        }
        catch (ArgumentException)
        {
            Container = null;
        }
    }

    public async Task InitializeAsync()
    {
        if (Container is not null)
        {
            await Container.StartAsync();
        }
    }

    public async Task DisposeAsync()
    {
        if (Container is not null)
        {
            await Container.DisposeAsync();
        }
    }
}
