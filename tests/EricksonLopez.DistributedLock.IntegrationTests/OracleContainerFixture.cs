// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using Testcontainers.Oracle;
using Xunit;

namespace EricksonLopez.DistributedLock.IntegrationTests;

public sealed class OracleContainerFixture : IAsyncLifetime
{
    public OracleContainer? Container { get; }

    public OracleContainerFixture()
    {
        if (string.Equals(Environment.GetEnvironmentVariable("ELDL_REQUIRE_DOCKER"), "1", StringComparison.Ordinal))
        {
            Container = new OracleBuilder("gvenzl/oracle-free:23-slim-faststart").Build();
            return;
        }

        try
        {
            Container = new OracleBuilder("gvenzl/oracle-free:23-slim-faststart").Build();
        }
        catch (ArgumentException)
        {
            Container = null;
        }
    }

    public async Task InitializeAsync()
    {
        if (Container is null)
        {
            return;
        }

        await Container.StartAsync();

        // Grant EXECUTE on SYS.DBMS_LOCK inside both CDB$ROOT and FREEPDB1 so SYSTEM/app user can invoke DBMS_LOCK
        await Container.ExecAsync([
            "sh", "-c",
            "sqlplus -s / as sysdba <<'EOF'\nGRANT EXECUTE ON SYS.DBMS_LOCK TO PUBLIC;\nALTER SESSION SET CONTAINER = FREEPDB1;\nGRANT EXECUTE ON SYS.DBMS_LOCK TO PUBLIC;\nEXIT;\nEOF"
        ]);
    }

    public async Task DisposeAsync()
    {
        if (Container is not null)
        {
            await Container.DisposeAsync();
        }
    }
}
