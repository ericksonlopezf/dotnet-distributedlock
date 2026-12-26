// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.IO;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.MariaDb;
using EricksonLopez.DistributedLock.MySql;
using EricksonLopez.DistributedLock.Oracle;
using EricksonLopez.DistributedLock.PostgreSql;
using EricksonLopez.DistributedLock.Redis;
using EricksonLopez.DistributedLock.Showcase.Infrastructure;
using EricksonLopez.DistributedLock.Showcase.Support;
using EricksonLopez.DistributedLock.Sqlite;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level09_MultiEngineShowcase : ILevel
{
    public int LevelNumber => 9;

    public string Title => "Multi-Engine Matrix (All 8 Packages)";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 9 — Multi-Engine Matrix",
            "DI registration, provider execution, and portability across all 8 official packages.");

        var dbPath = Path.Combine(Path.GetTempPath(), $"showcase_matrix_{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={dbPath};";

        try
        {
            // 1. PostgreSQL DI registrations (DbConnection & IDbConnection) + LocalDb execution
            var pgServices = new ServiceCollection();
            pgServices.AddLogging();
            pgServices.AddPostgresDistributedLock(
                _ => (DbConnection)new LocalDbConnection(),
                options => options.CommandTimeoutSeconds = 15);
            await using (var pgSp = pgServices.BuildServiceProvider())
            {
                var pgProvider = pgSp.GetRequiredService<IDistributedLockProvider>();
                await ExecuteBusinessServiceAgnosticAsync(pgProvider, "matrix:pg:report");
            }

            var pgIdbServices = new ServiceCollection();
            pgIdbServices.AddLogging();
            pgIdbServices.AddPostgresDistributedLock(
                _ => (IDbConnection)new LocalDbConnection(),
                options => options.JitterRatio = 0.25);

            // 2. SQL Server DI registrations (connection string & factory) + LocalDb execution
            var sqlServices = new ServiceCollection();
            sqlServices.AddLogging();
            sqlServices.AddSqlServerDistributedLock(
                "Server=localhost;Database=Locks;Trusted_Connection=True;",
                options => options.CommandTimeoutSeconds = 20);
            var sqlFactoryServices = new ServiceCollection();
            sqlFactoryServices.AddLogging();
            sqlFactoryServices.AddSqlServerDistributedLock(
                () => new LocalDbConnection(),
                options => options.NormalizeCase = true);
            await using (var sqlSp = sqlFactoryServices.BuildServiceProvider())
            {
                await ExecuteBusinessServiceAgnosticAsync(sqlSp.GetRequiredService<IDistributedLockProvider>(), "matrix:sqlserver:report");
            }

            // 3. MySQL DI registrations (connection string & factory) + LocalDb execution
            var mySqlStrServices = new ServiceCollection();
            mySqlStrServices.AddLogging();
            mySqlStrServices.AddMySqlDistributedLock(
                "Server=localhost;Database=locks;Uid=app;Pwd=secret;",
                options => options.ScopeToDatabase = true);
            var mySqlFactoryServices = new ServiceCollection();
            mySqlFactoryServices.AddLogging();
            mySqlFactoryServices.AddMySqlDistributedLock(
                () => new LocalDbConnection(),
                options => options.DatabaseScope = "matrix");
            await using (var mySqlSp = mySqlFactoryServices.BuildServiceProvider())
            {
                await ExecuteBusinessServiceAgnosticAsync(mySqlSp.GetRequiredService<IDistributedLockProvider>(), "matrix:mysql:report");
            }

            // 4. MariaDB DI registrations (connection string & factory) + LocalDb execution
            var mariaStrServices = new ServiceCollection();
            mariaStrServices.AddLogging();
            mariaStrServices.AddMariaDbDistributedLock(
                "Server=localhost;Database=locks;Uid=app;Pwd=secret;",
                options => options.ScopeToDatabase = true);
            var mariaFactoryServices = new ServiceCollection();
            mariaFactoryServices.AddLogging();
            mariaFactoryServices.AddMariaDbDistributedLock(
                () => new LocalDbConnection(),
                options => options.DatabaseScope = "matrix");
            await using (var mariaSp = mariaFactoryServices.BuildServiceProvider())
            {
                await ExecuteBusinessServiceAgnosticAsync(mariaSp.GetRequiredService<IDistributedLockProvider>(), "matrix:mariadb:report");
            }

            // 5. Oracle DI registrations (connection string & factory) + LocalDb execution
            var oracleStrServices = new ServiceCollection();
            oracleStrServices.AddLogging();
            oracleStrServices.AddOracleDistributedLock(
                "Data Source=localhost:1521/XEPDB1;User Id=app;Password=secret;",
                options => options.CommandTimeoutSeconds = 20);
            var oracleFactoryServices = new ServiceCollection();
            oracleFactoryServices.AddLogging();
            oracleFactoryServices.AddOracleDistributedLock(
                () => new LocalDbConnection(),
                options => options.BackoffJitter = true);
            await using (var oracleSp = oracleFactoryServices.BuildServiceProvider())
            {
                await ExecuteBusinessServiceAgnosticAsync(oracleSp.GetRequiredService<IDistributedLockProvider>(), "matrix:oracle:report");
            }

            // 6. Redis DI registrations (explicit multiplexer + DI-resolved multiplexer) via LocalRedisHarness
            var multiplexer = LocalRedisHarness.CreateMultiplexer();
            var redisServices = new ServiceCollection();
            redisServices.AddLogging();
            ConfigureExplicitRedisMultiplexer(redisServices, multiplexer);
            await using (var redisSp = redisServices.BuildServiceProvider())
            {
                await ExecuteBusinessServiceAgnosticAsync(redisSp.GetRequiredService<IDistributedLockProvider>(), "matrix:redis:report");
            }

            var redisDiServices = new ServiceCollection();
            redisDiServices.AddLogging();
            redisDiServices.AddSingleton(multiplexer);
            redisDiServices.AddRedisDistributedLock(options =>
            {
                options.KeyPrefix = "showcase:di:";
                options.DefaultExpiry = TimeSpan.FromSeconds(30);
            });
            await using (var redisDiSp = redisDiServices.BuildServiceProvider())
            {
                await ExecuteBusinessServiceAgnosticAsync(redisDiSp.GetRequiredService<IDistributedLockProvider>(), "matrix:redis-di:report");
            }

            // 7. SQLite DI registrations (connectionString & factory) + explicit Dispose()
            var sqliteServices = new ServiceCollection();
            sqliteServices.AddLogging(b => b.AddConsole().SetMinimumLevel(LogLevel.Warning));
            sqliteServices.AddSqliteDistributedLock(connectionString);
            await using (var sp = sqliteServices.BuildServiceProvider())
            {
                await ExecuteBusinessServiceAgnosticAsync(sp.GetRequiredService<IDistributedLockProvider>(), "matrix:sqlite:report");
            }

            using var directSqlite = new SqliteDistributedLockProvider(
                () => (DbConnection)new SqliteConnection(connectionString),
                NullLogger<SqliteDistributedLockProvider>.Instance);
            await ExecuteBusinessServiceAgnosticAsync(directSqlite, "matrix:sqlite-direct:report");

            ConsoleUi.PrintSuccess("All 8 packages verified identically through IDistributedLockProvider.");
        }
        finally
        {
            try { if (File.Exists(dbPath)) File.Delete(dbPath); } catch { /* Ignore cleanup failure */ }
        }
    }

    public static IServiceCollection ConfigureExplicitRedisMultiplexer(
        IServiceCollection services,
        IConnectionMultiplexer multiplexer)
    {
        return services.AddRedisDistributedLock(multiplexer, options =>
        {
            options.KeyPrefix = "showcase:explicit:";
            options.BackoffJitter = true;
        });
    }

    private static async Task ExecuteBusinessServiceAgnosticAsync(IDistributedLockProvider provider, string resourceId)
    {
        var result = await provider.ExecuteWithLockAsync(resourceId, async ct =>
        {
            await Task.Delay(5, ct);
        });

        if (result.IsFailure)
        {
            throw new InvalidOperationException($"Agnostic lock execution failed for '{resourceId}': {result.Error.Code}");
        }

        ConsoleUi.PrintInfo($"[Agnostic Service] '{provider.GetType().Name}' executed & released '{resourceId}'.");
    }
}
