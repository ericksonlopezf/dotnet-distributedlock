// Copyright © Erickson Lopez. MIT License.
using System;
using System.IO;
using System.Text.Json;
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
using EricksonLopez.DistributedLock.SqlServer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level02_FullConfiguration : ILevel
{
    public int LevelNumber => 2;

    public string Title => "Complete Configuration, Options Validation & Native AOT";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 2 — Complete Configuration & Native AOT Serialization",
            "All 7 dialect *Options classes with Validate(), OpenTelemetry metrics, and JsonSerializerContext.");

        var dbPath = Path.Combine(Path.GetTempPath(), $"showcase_config_{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={dbPath};";

        try
        {
            var services = new ServiceCollection();
            services.AddLogging(b => b.AddConsole().SetMinimumLevel(LogLevel.Warning));

            // 1. SQLite — all properties + explicit Validate()
            var sqliteProbe = new SqliteLockOptions
            {
                CommandTimeoutSeconds = 15,
                RetryInterval = TimeSpan.FromMilliseconds(40),
                MaxRetryInterval = TimeSpan.FromMilliseconds(400),
                BackoffJitter = true,
                LockTtl = TimeSpan.FromSeconds(45),
                KeepaliveCadence = TimeSpan.FromSeconds(15)
            };
            sqliteProbe.Validate();

            services.AddSqliteDistributedLock(connectionString, options =>
            {
                options.CommandTimeoutSeconds = sqliteProbe.CommandTimeoutSeconds;
                options.RetryInterval = sqliteProbe.RetryInterval;
                options.MaxRetryInterval = sqliteProbe.MaxRetryInterval;
                options.BackoffJitter = sqliteProbe.BackoffJitter;
                options.LockTtl = sqliteProbe.LockTtl;
                options.KeepaliveCadence = sqliteProbe.KeepaliveCadence;
            });

            // 2. PostgreSQL — all properties + Validate() + GenerateLockId
            var pgOptions = new PostgresLockOptions
            {
                KeepaliveCadence = TimeSpan.FromSeconds(30),
                InitialPollingInterval = TimeSpan.FromMilliseconds(20),
                MaxPollingInterval = TimeSpan.FromMilliseconds(300),
                JitterRatio = 0.30,
                CommandTimeoutSeconds = 20
            };
            pgOptions.Validate();
            var samplePgLockId = PostgresDistributedLockProvider.GenerateLockId("config:demo:resource");
            ConsoleUi.PrintMetric("PostgreSQL GenerateLockId('config:demo:resource')", samplePgLockId);

            // 3. SQL Server — all properties including NormalizeCase + Validate()
            var sqlServerOptions = new SqlServerLockOptions
            {
                CommandTimeoutSeconds = 25,
                KeepaliveCadence = TimeSpan.FromSeconds(10),
                NormalizeCase = true,
                RetryInterval = TimeSpan.FromMilliseconds(60),
                BackoffJitter = true
            };
            sqlServerOptions.Validate();
            ConsoleUi.PrintMetric("SQL Server NormalizeCase", sqlServerOptions.NormalizeCase);

            // 4. MySQL — all properties including ScopeToDatabase, DatabaseScope, MaxAcquisitionTimeoutSeconds + Validate()
            var mySqlOptions = new MySqlLockOptions
            {
                CommandTimeoutSeconds = 30,
                KeepaliveCadence = TimeSpan.FromSeconds(10),
                ScopeToDatabase = true,
                DatabaseScope = "tenant_alpha",
                MaxAcquisitionTimeoutSeconds = 120,
                RetryInterval = TimeSpan.FromMilliseconds(50),
                BackoffJitter = true
            };
            mySqlOptions.Validate();
            ConsoleUi.PrintMetric("MySQL DatabaseScope", mySqlOptions.DatabaseScope!);

            // 5. MariaDB — all properties including ScopeToDatabase, DatabaseScope, MaxAcquisitionTimeoutSeconds + Validate()
            var mariaDbOptions = new MariaDbLockOptions
            {
                CommandTimeoutSeconds = 30,
                KeepaliveCadence = TimeSpan.FromSeconds(10),
                ScopeToDatabase = false,
                DatabaseScope = "tenant_beta",
                MaxAcquisitionTimeoutSeconds = 180,
                RetryInterval = TimeSpan.FromMilliseconds(50),
                BackoffJitter = true
            };
            mariaDbOptions.Validate();
            ConsoleUi.PrintMetric("MariaDB MaxAcquisitionTimeoutSeconds", mariaDbOptions.MaxAcquisitionTimeoutSeconds, "s");

            // 6. Oracle — all properties + Validate()
            var oracleOptions = new OracleLockOptions
            {
                CommandTimeoutSeconds = 30,
                KeepaliveCadence = TimeSpan.FromSeconds(10),
                RetryInterval = TimeSpan.FromMilliseconds(50),
                BackoffJitter = true
            };
            oracleOptions.Validate();
            ConsoleUi.PrintMetric("Oracle CommandTimeoutSeconds", oracleOptions.CommandTimeoutSeconds, "s");

            // 7. Redis — all properties including MaxRetryInterval + Validate()
            var redisOptions = new RedisLockOptions
            {
                DefaultExpiry = TimeSpan.FromSeconds(30),
                KeyPrefix = "corp:app:locks:",
                KeepaliveCadence = TimeSpan.FromSeconds(10),
                RetryInterval = TimeSpan.FromMilliseconds(50),
                MaxRetryInterval = TimeSpan.FromMilliseconds(500),
                BackoffJitter = true
            };
            redisOptions.Validate();
            ConsoleUi.PrintMetric("Redis KeyPrefix", redisOptions.KeyPrefix);

            // 8. OpenTelemetry — bounded cardinality default + provider-tagged overloads
            var previousHighCard = DistributedLockMetrics.IncludeHighCardinalityTags;
            try
            {
                DistributedLockMetrics.IncludeHighCardinalityTags = false;
                DistributedLockMetrics.RecordAcquisition("config:demo:resource", DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, "sqlite");
                DistributedLockMetrics.RecordWaitDuration("config:demo:resource", DistributedLockMetrics.LockTypeSession, DistributedLockMetrics.StatusAcquired, 12.45, "sqlite");
                DistributedLockMetrics.RecordHoldDuration("config:demo:resource", DistributedLockMetrics.LockTypeSession, 45.80, "sqlite");
                DistributedLockMetrics.RecordLockLost("config:demo:resource", samplePgLockId, "sqlite");
            }
            finally
            {
                DistributedLockMetrics.IncludeHighCardinalityTags = previousHighCard;
            }

            ConsoleUi.PrintSuccess($"Metrics emitted to Meter '{DistributedLockMetrics.MeterName}' v{DistributedLockMetrics.MeterVersion}.");

            await using var sp = services.BuildServiceProvider();
            var provider = sp.GetRequiredService<IDistributedLockProvider>();

            // 9. Bounded TryAcquireHandleAsync & Native AOT JsonSerializerContext serialization
            var handleResult = await provider.TryAcquireHandleAsync("config:demo:resource", TimeSpan.FromSeconds(2));
            if (handleResult.IsSuccess)
            {
                await using var handle = handleResult.Value;
                var snapshot = new LockDiagnosticSnapshot(
                    Provider: "sqlite",
                    ResourceId: handle.ResourceId,
                    LockId: handle.LockId,
                    FencingToken: handle.FencingToken,
                    Outcome: DistributedLockMetrics.StatusAcquired,
                    ElapsedMs: 1.5,
                    HighCardinalityTagsEnabled: DistributedLockMetrics.IncludeHighCardinalityTags);

                var json = JsonSerializer.Serialize(snapshot, ShowcaseJsonContext.Default.LockDiagnosticSnapshot);
                var roundTrip = JsonSerializer.Deserialize(json, ShowcaseJsonContext.Default.LockDiagnosticSnapshot);
                ConsoleUi.PrintInfo($"AOT JSON snapshot serialized & round-tripped (FencingToken={roundTrip?.FencingToken}).");
            }

            // 10. ExecuteWithLockAsync(string, TimeSpan, action)
            var scopeResult = await provider.ExecuteWithLockAsync(
                "config:scope:demo",
                TimeSpan.FromSeconds(2),
                async ct =>
                {
                    ConsoleUi.PrintInfo("  -> Inside scope guard with bounded timeout.");
                    await Task.Delay(15, ct);
                });

            if (scopeResult.IsSuccess)
            {
                ConsoleUi.PrintSuccess("ExecuteWithLockAsync(resourceId, timeout, action) completed successfully.");
            }
        }
        finally
        {
            try { if (File.Exists(dbPath)) File.Delete(dbPath); } catch { /* Ignore cleanup failure */ }
        }
    }
}
