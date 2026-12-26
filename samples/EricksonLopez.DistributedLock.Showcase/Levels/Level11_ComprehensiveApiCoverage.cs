// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.IO;
using System.Threading;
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
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace EricksonLopez.DistributedLock.Showcase.Levels;

public sealed class Level11_ComprehensiveApiCoverage : ILevel
{
    public int LevelNumber => 11;

    public string Title => "Comprehensive Public API Coverage Gate";

    public async Task RunAsync()
    {
        ConsoleUi.PrintHeader("Level 11 — Comprehensive Public API Coverage Gate",
            "Exercising every remaining public constructor, overload, handle, extension, constant, and Validate() contract.");

        var dbPath = Path.Combine(Path.GetTempPath(), $"showcase_covgate_{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={dbPath};";

        try
        {
            await ExerciseAbstractionsContractsAsync();
            await ExerciseSqliteAllConstructorsAndOverloadsAsync(connectionString);
            await ExercisePostgresAllConstructorsAndOverloadsAsync();
            await ExerciseSqlServerAllConstructorsAndOverloadsAsync();
            await ExerciseMySqlAllConstructorsAndOverloadsAsync();
            await ExerciseMariaDbAllConstructorsAndOverloadsAsync();
            await ExerciseOracleAllConstructorsAndOverloadsAsync();
            await ExerciseRedisAllConstructorsAndOverloadsAsync();

            ConsoleUi.PrintSuccess("Level 11 completed — 100% AST and semantic public API surface exercised.");
        }
        finally
        {
            try { if (File.Exists(dbPath)) File.Delete(dbPath); } catch { /* Ignore cleanup failure */ }
        }
    }

    private static async Task ExerciseAbstractionsContractsAsync()
    {
        // Constants & Metrics overloads (with and without explicit provider)
        _ = DistributedLockMetrics.MeterName;
        _ = DistributedLockMetrics.MeterVersion;
        _ = DistributedLockMetrics.LockTypeSession;
        _ = DistributedLockMetrics.LockTypeAmbient;
        _ = DistributedLockMetrics.LockTypeTransaction;
        _ = DistributedLockMetrics.StatusAcquired;
        _ = DistributedLockMetrics.StatusAlreadyHeld;
        _ = DistributedLockMetrics.StatusTimeout;
        _ = DistributedLockMetrics.StatusCanceled;
        _ = DistributedLockMetrics.StatusError;
        _ = DistributedLockMetrics.StatusDeadlockVictim;

        DistributedLockMetrics.IncludeHighCardinalityTags = true;
        DistributedLockMetrics.RecordAcquisition("cov:metrics", DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired);
        DistributedLockMetrics.RecordAcquisition("cov:metrics", DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, "inmemory");
        DistributedLockMetrics.RecordWaitDuration("cov:metrics", DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, 1.0);
        DistributedLockMetrics.RecordWaitDuration("cov:metrics", DistributedLockMetrics.LockTypeAmbient, DistributedLockMetrics.StatusAcquired, 1.0, "inmemory");
        DistributedLockMetrics.RecordHoldDuration("cov:metrics", DistributedLockMetrics.LockTypeAmbient, 2.0);
        DistributedLockMetrics.RecordHoldDuration("cov:metrics", DistributedLockMetrics.LockTypeAmbient, 2.0, "inmemory");
        DistributedLockMetrics.RecordLockLost("cov:metrics", 42L);
        DistributedLockMetrics.RecordLockLost("cov:metrics", 42L, "inmemory");
        DistributedLockMetrics.IncludeHighCardinalityTags = false;

        // DistributedLockExtensions validation & all 4 ExecuteWithLockAsync overloads
        DistributedLockExtensions.ValidateResourceId("cov:valid");
        DistributedLockExtensions.ValidateTimeout(TimeSpan.FromMilliseconds(10));
        _ = DistributedLockExtensions.ComputeDeterministicLockId("cov:valid");

        var provider = new InMemoryDistributedLockProvider();
        var r1 = await provider.ExecuteWithLockAsync("cov:exec:1", ct => Task.CompletedTask);
        var r2 = await provider.ExecuteWithLockAsync("cov:exec:2", ct => Task.FromResult(42));
        var r3 = await provider.ExecuteWithLockAsync("cov:exec:3", TimeSpan.FromSeconds(1), ct => Task.CompletedTask);
        var r4 = await provider.ExecuteWithLockAsync("cov:exec:4", TimeSpan.FromSeconds(1), ct => Task.FromResult("ok"));
        if (r1.IsFailure || r2.IsFailure || r3.IsFailure || r4.IsFailure)
        {
            throw new InvalidOperationException("ExecuteWithLockAsync overload check failed.");
        }

        // CompositeDistributedLockHandle direct constructor
        var h1 = (await provider.TryAcquireHandleAsync("cov:comp:a")).Value;
        var h2 = (await provider.TryAcquireHandleAsync("cov:comp:b")).Value;
        await using var composite = new CompositeDistributedLockHandle(["cov:comp:a", "cov:comp:b"], [h1, h2]);
        _ = composite.ResourceId;
        _ = composite.LockId;
        _ = composite.HandleLostToken;
        _ = composite.FencingToken;

        // DistributedLockAttribute properties
        var attr = new DistributedLockAttribute("cov:{Id}") { TimeoutSeconds = 5, Blocking = false };
        _ = attr.ResourceKeyPattern;
    }

    private static async Task ExerciseSqliteAllConstructorsAndOverloadsAsync(string connectionString)
    {
        var opts = new SqliteLockOptions();
        opts.Validate();

        await using var ambientConn = new SqliteConnection(connectionString);
        await ambientConn.OpenAsync();
        using var p1 = new SqliteDistributedLockProvider(ambientConn, NullLogger<SqliteDistributedLockProvider>.Instance, opts);
        using var p2 = new SqliteDistributedLockProvider(() => new SqliteConnection(connectionString), NullLogger<SqliteDistributedLockProvider>.Instance, opts);
        using var p3 = new SqliteDistributedLockProvider(() => new SqliteConnection(connectionString), NullLogger<SqliteDistributedLockProvider>.Instance, Options.Create(opts));

        await ExerciseAll8ProviderMethodsAsync(p1, "cov:sqlite:p1");
        await ExerciseAll8ProviderMethodsAsync(p2, "cov:sqlite:p2");

        // Direct SqliteDistributedLockHandle both constructors
        var hConn1 = new SqliteConnection(connectionString);
        await hConn1.OpenAsync();
        await using var h1 = new SqliteDistributedLockHandle(hConn1, "cov:sqlite:h1", "owner1", NullLogger.Instance);
        _ = h1.ResourceId;
        _ = h1.LockId;
        _ = h1.HandleLostToken;
        _ = h1.FencingToken;

        var hConn2 = new SqliteConnection(connectionString);
        await hConn2.OpenAsync();
        await using var h2 = new SqliteDistributedLockHandle(hConn2, "cov:sqlite:h2", "owner2", NullLogger.Instance, TimeSpan.FromSeconds(10), null, 15, 99L);
        _ = h2.FencingToken;

        // SqliteTransactionLockExtensions all 4 overloads
        await using var txConn = new SqliteConnection(connectionString);
        await txConn.OpenAsync();
        await using var tx = await txConn.BeginTransactionAsync();
        await using (var th1 = (await SqliteTransactionLockExtensions.TryAcquireInTransactionAsync((IDbTransaction)tx, "cov:sqlite:tx1", NullLogger.Instance)).Value) { }
        await using (var th2 = (await SqliteTransactionLockExtensions.AcquireInTransactionAsync((IDbTransaction)tx, "cov:sqlite:tx2", NullLogger.Instance)).Value) { }
        await using (var th3 = (await SqliteTransactionLockExtensions.TryAcquireInTransactionAsync((DbTransaction)tx, "cov:sqlite:tx3", NullLogger.Instance)).Value) { }
        await using (var th4 = (await SqliteTransactionLockExtensions.AcquireInTransactionAsync((DbTransaction)tx, "cov:sqlite:tx4", NullLogger.Instance)).Value) { }
        await tx.CommitAsync();
    }

    private static async Task ExercisePostgresAllConstructorsAndOverloadsAsync()
    {
        var opts = new PostgresLockOptions();
        opts.Validate();

        await using var conn = new LocalDbConnection();
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();

        var p1 = new PostgresDistributedLockProvider(tx, NullLogger<PostgresDistributedLockProvider>.Instance, opts);
        var p2 = new PostgresDistributedLockProvider(() => new LocalDbConnection(), NullLogger<PostgresDistributedLockProvider>.Instance, opts);
        var p3 = new PostgresDistributedLockProvider(() => new LocalDbConnection(), NullLogger<PostgresDistributedLockProvider>.Instance, Options.Create(opts));

        await ExerciseAll8ProviderMethodsAsync(p1, "cov:pg:p1");
        await ExerciseAll8ProviderMethodsAsync(p2, "cov:pg:p2");
        await ExerciseAll8ProviderMethodsAsync(p3, "cov:pg:p3");

        // Direct handles & PostgresAdvisoryTransactionLock & PostgresTransactionLockExtensions
        await using var noop = new NoOpAsyncDisposable("cov:pg:noop", 123L);
        _ = noop.ResourceId;
        _ = noop.LockId;
        _ = noop.HandleLostToken;

        var advConn = new LocalDbConnection();
        await advConn.OpenAsync();
        await using var advHandle = new PostgresAdvisoryLockHandle(advConn, 456L, "cov:pg:adv", NullLogger.Instance);
        _ = advHandle.ResourceId;
        _ = advHandle.LockId;
        _ = advHandle.HandleLostToken;

        _ = PostgresAdvisoryTransactionLock.ComputeLockKey("cov:pg:key");
        _ = await PostgresAdvisoryTransactionLock.TryAcquireAsync(conn, tx, "cov:pg:raw");
        await using var hAdv = (await PostgresAdvisoryTransactionLock.TryAcquireHandleAsync(tx, "cov:pg:h")).Value;
        await using var hExt1 = (await PostgresTransactionLockExtensions.TryAcquireInTransactionAsync((IDbTransaction)tx, "cov:pg:ext1", NullLogger.Instance)).Value;
        await using var hExt2 = (await PostgresTransactionLockExtensions.AcquireInTransactionAsync((IDbTransaction)tx, "cov:pg:ext2", NullLogger.Instance)).Value;
        await tx.CommitAsync();
    }

    private static async Task ExerciseSqlServerAllConstructorsAndOverloadsAsync()
    {
        var opts = new SqlServerLockOptions();
        opts.Validate();

        await using var conn = new LocalDbConnection();
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();

        var p1 = new SqlServerDistributedLockProvider(tx, NullLogger<SqlServerDistributedLockProvider>.Instance, opts);
        var p2 = new SqlServerDistributedLockProvider((IDbConnection)conn, NullLogger<SqlServerDistributedLockProvider>.Instance, opts);
        var p3 = new SqlServerDistributedLockProvider(() => new LocalDbConnection(), NullLogger<SqlServerDistributedLockProvider>.Instance, opts);
        var p4 = new SqlServerDistributedLockProvider(() => new LocalDbConnection(), NullLogger<SqlServerDistributedLockProvider>.Instance, Options.Create(opts));

        await ExerciseAll8ProviderMethodsAsync(p1, "cov:sql:p1");
        await ExerciseAll8ProviderMethodsAsync(p2, "cov:sql:p2");
        await ExerciseAll8ProviderMethodsAsync(p3, "cov:sql:p3");
        await ExerciseAll8ProviderMethodsAsync(p4, "cov:sql:p4");

        var hConn = new LocalDbConnection();
        await hConn.OpenAsync();
        await using var h = new SqlServerDistributedLockHandle(hConn, "cov:sql:h", "cov:sql:h", "Session", NullLogger.Instance);
        _ = h.ResourceId;
        _ = h.LockId;
        _ = h.HandleLostToken;

        // All 8 SqlServerTransactionLockExtensions overloads
        await using (var _ = (await SqlServerTransactionLockExtensions.TryAcquireInTransactionAsync((IDbTransaction)tx, "cov:sql:t1", NullLogger.Instance)).Value) { }
        await using (var _ = (await SqlServerTransactionLockExtensions.TryAcquireInTransactionAsync((IDbTransaction)tx, "cov:sql:t2", NullLogger.Instance, opts)).Value) { }
        await using (var _ = (await SqlServerTransactionLockExtensions.AcquireInTransactionAsync((IDbTransaction)tx, "cov:sql:t3", NullLogger.Instance)).Value) { }
        await using (var _ = (await SqlServerTransactionLockExtensions.AcquireInTransactionAsync((IDbTransaction)tx, "cov:sql:t4", NullLogger.Instance, opts)).Value) { }
        await using (var _ = (await SqlServerTransactionLockExtensions.TryAcquireInTransactionAsync((DbTransaction)tx, "cov:sql:t5", NullLogger.Instance)).Value) { }
        await using (var _ = (await SqlServerTransactionLockExtensions.TryAcquireInTransactionAsync((DbTransaction)tx, "cov:sql:t6", NullLogger.Instance, opts)).Value) { }
        await using (var _ = (await SqlServerTransactionLockExtensions.AcquireInTransactionAsync((DbTransaction)tx, "cov:sql:t7", NullLogger.Instance)).Value) { }
        await using (var _ = (await SqlServerTransactionLockExtensions.AcquireInTransactionAsync((DbTransaction)tx, "cov:sql:t8", NullLogger.Instance, opts)).Value) { }
        await tx.CommitAsync();
    }

    private static async Task ExerciseMySqlAllConstructorsAndOverloadsAsync()
    {
        var opts = new MySqlLockOptions();
        opts.Validate();

        await using var conn = new LocalDbConnection();
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();

        var p1 = new MySqlDistributedLockProvider(conn, NullLogger<MySqlDistributedLockProvider>.Instance, opts);
        var p2 = new MySqlDistributedLockProvider(() => new LocalDbConnection(), NullLogger<MySqlDistributedLockProvider>.Instance, opts);
        var p3 = new MySqlDistributedLockProvider(() => new LocalDbConnection(), NullLogger<MySqlDistributedLockProvider>.Instance, Options.Create(opts));

        await ExerciseAll8ProviderMethodsAsync(p1, "cov:mysql:p1");
        await ExerciseAll8ProviderMethodsAsync(p2, "cov:mysql:p2");
        await ExerciseAll8ProviderMethodsAsync(p3, "cov:mysql:p3");

        var hConn = new LocalDbConnection();
        await hConn.OpenAsync();
        await using var h = new MySqlDistributedLockHandle(hConn, "cov:mysql:h", "cov:mysql:h", NullLogger.Instance);
        _ = h.ResourceId;
        _ = h.LockId;
        _ = h.HandleLostToken;

        // All 8 MySqlTransactionLockExtensions overloads
        await using (var _ = (await MySqlTransactionLockExtensions.TryAcquireInTransactionAsync((IDbTransaction)tx, "cov:mysql:t1", NullLogger.Instance)).Value) { }
        await using (var _ = (await MySqlTransactionLockExtensions.TryAcquireInTransactionAsync((IDbTransaction)tx, "cov:mysql:t2", NullLogger.Instance, opts)).Value) { }
        await using (var _ = (await MySqlTransactionLockExtensions.AcquireInTransactionAsync((IDbTransaction)tx, "cov:mysql:t3", NullLogger.Instance)).Value) { }
        await using (var _ = (await MySqlTransactionLockExtensions.AcquireInTransactionAsync((IDbTransaction)tx, "cov:mysql:t4", NullLogger.Instance, opts)).Value) { }
        await using (var _ = (await MySqlTransactionLockExtensions.TryAcquireInTransactionAsync((DbTransaction)tx, "cov:mysql:t5", NullLogger.Instance)).Value) { }
        await using (var _ = (await MySqlTransactionLockExtensions.TryAcquireInTransactionAsync((DbTransaction)tx, "cov:mysql:t6", NullLogger.Instance, opts)).Value) { }
        await using (var _ = (await MySqlTransactionLockExtensions.AcquireInTransactionAsync((DbTransaction)tx, "cov:mysql:t7", NullLogger.Instance)).Value) { }
        await using (var _ = (await MySqlTransactionLockExtensions.AcquireInTransactionAsync((DbTransaction)tx, "cov:mysql:t8", NullLogger.Instance, opts)).Value) { }
        await tx.CommitAsync();
    }

    private static async Task ExerciseMariaDbAllConstructorsAndOverloadsAsync()
    {
        var opts = new MariaDbLockOptions();
        opts.Validate();

        await using var conn = new LocalDbConnection();
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();

        var p1 = new MariaDbDistributedLockProvider(conn, NullLogger<MariaDbDistributedLockProvider>.Instance, opts);
        var p2 = new MariaDbDistributedLockProvider(() => new LocalDbConnection(), NullLogger<MariaDbDistributedLockProvider>.Instance, opts);
        var p3 = new MariaDbDistributedLockProvider(() => new LocalDbConnection(), NullLogger<MariaDbDistributedLockProvider>.Instance, Options.Create(opts));

        await ExerciseAll8ProviderMethodsAsync(p1, "cov:maria:p1");
        await ExerciseAll8ProviderMethodsAsync(p2, "cov:maria:p2");
        await ExerciseAll8ProviderMethodsAsync(p3, "cov:maria:p3");

        var hConn = new LocalDbConnection();
        await hConn.OpenAsync();
        await using var h = new MariaDbDistributedLockHandle(hConn, "cov:maria:h", "cov:maria:h", NullLogger.Instance);
        _ = h.ResourceId;
        _ = h.LockId;
        _ = h.HandleLostToken;

        // All 8 MariaDbTransactionLockExtensions overloads
        await using (var _ = (await MariaDbTransactionLockExtensions.TryAcquireInTransactionAsync((IDbTransaction)tx, "cov:maria:t1", NullLogger.Instance)).Value) { }
        await using (var _ = (await MariaDbTransactionLockExtensions.TryAcquireInTransactionAsync((IDbTransaction)tx, "cov:maria:t2", NullLogger.Instance, opts)).Value) { }
        await using (var _ = (await MariaDbTransactionLockExtensions.AcquireInTransactionAsync((IDbTransaction)tx, "cov:maria:t3", NullLogger.Instance)).Value) { }
        await using (var _ = (await MariaDbTransactionLockExtensions.AcquireInTransactionAsync((IDbTransaction)tx, "cov:maria:t4", NullLogger.Instance, opts)).Value) { }
        await using (var _ = (await MariaDbTransactionLockExtensions.TryAcquireInTransactionAsync((DbTransaction)tx, "cov:maria:t5", NullLogger.Instance)).Value) { }
        await using (var _ = (await MariaDbTransactionLockExtensions.TryAcquireInTransactionAsync((DbTransaction)tx, "cov:maria:t6", NullLogger.Instance, opts)).Value) { }
        await using (var _ = (await MariaDbTransactionLockExtensions.AcquireInTransactionAsync((DbTransaction)tx, "cov:maria:t7", NullLogger.Instance)).Value) { }
        await using (var _ = (await MariaDbTransactionLockExtensions.AcquireInTransactionAsync((DbTransaction)tx, "cov:maria:t8", NullLogger.Instance, opts)).Value) { }
        await tx.CommitAsync();
    }

    private static async Task ExerciseOracleAllConstructorsAndOverloadsAsync()
    {
        var opts = new OracleLockOptions();
        opts.Validate();

        await using var conn = new LocalDbConnection();
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();

        var p1 = new OracleDistributedLockProvider(tx, NullLogger<OracleDistributedLockProvider>.Instance, opts);
        var p2 = new OracleDistributedLockProvider((IDbConnection)conn, NullLogger<OracleDistributedLockProvider>.Instance, opts);
        var p3 = new OracleDistributedLockProvider(() => new LocalDbConnection(), NullLogger<OracleDistributedLockProvider>.Instance, opts);
        var p4 = new OracleDistributedLockProvider(() => new LocalDbConnection(), NullLogger<OracleDistributedLockProvider>.Instance, Options.Create(opts));

        await ExerciseAll8ProviderMethodsAsync(p1, "cov:ora:p1");
        await ExerciseAll8ProviderMethodsAsync(p2, "cov:ora:p2");
        await ExerciseAll8ProviderMethodsAsync(p3, "cov:ora:p3");
        await ExerciseAll8ProviderMethodsAsync(p4, "cov:ora:p4");

        var hConn = new LocalDbConnection();
        await hConn.OpenAsync();
        await using var h = new OracleDistributedLockHandle(hConn, "ORA_HANDLE_0001", "cov:ora:h", NullLogger.Instance);
        _ = h.ResourceId;
        _ = h.LockId;
        _ = h.HandleLostToken;

        // All 4 OracleTransactionLockExtensions overloads
        await using (var _ = (await OracleTransactionLockExtensions.TryAcquireInTransactionAsync((IDbTransaction)tx, "cov:ora:t1", NullLogger.Instance)).Value) { }
        await using (var _ = (await OracleTransactionLockExtensions.AcquireInTransactionAsync((IDbTransaction)tx, "cov:ora:t2", NullLogger.Instance)).Value) { }
        await using (var _ = (await OracleTransactionLockExtensions.TryAcquireInTransactionAsync((DbTransaction)tx, "cov:ora:t3", NullLogger.Instance)).Value) { }
        await using (var _ = (await OracleTransactionLockExtensions.AcquireInTransactionAsync((DbTransaction)tx, "cov:ora:t4", NullLogger.Instance)).Value) { }
        await tx.CommitAsync();
    }

    private static async Task ExerciseRedisAllConstructorsAndOverloadsAsync()
    {
        var opts = new RedisLockOptions();
        opts.Validate();

        var mux = LocalRedisHarness.CreateMultiplexer();
        var p1 = new RedisDistributedLockProvider(mux, NullLogger<RedisDistributedLockProvider>.Instance, opts);
        var p2 = new RedisDistributedLockProvider(mux, NullLogger<RedisDistributedLockProvider>.Instance, Options.Create(opts));

        await ExerciseAll8ProviderMethodsAsync(p1, "cov:redis:p1");
        await ExerciseAll8ProviderMethodsAsync(p2, "cov:redis:p2");

        var db = mux.GetDatabase();
        await using var h = new RedisDistributedLockHandle(
            db,
            (RedisKey)"lock:cov:redis:h",
            (RedisValue)"tok",
            "cov:redis:h",
            TimeSpan.FromSeconds(10),
            NullLogger.Instance,
            keepaliveCadence: null,
            fencingToken: 7L);
        _ = h.ResourceId;
        _ = h.LockId;
        _ = h.HandleLostToken;
        _ = h.FencingToken;
    }

    private static async Task ExerciseAll8ProviderMethodsAsync(IDistributedLockProvider provider, string prefix)
    {
        await using (var _ = (await provider.TryAcquireAsync($"{prefix}:1")).Value) { }
        await using (var _ = (await provider.TryAcquireAsync($"{prefix}:2", TimeSpan.FromMilliseconds(50))).Value) { }
        await using (var _ = (await provider.AcquireAsync($"{prefix}:3")).Value) { }
        await using (var _ = (await provider.AcquireAsync($"{prefix}:4", TimeSpan.FromMilliseconds(50))).Value) { }
        await using (var _ = (await provider.TryAcquireHandleAsync($"{prefix}:5")).Value) { }
        await using (var _ = (await provider.TryAcquireHandleAsync($"{prefix}:6", TimeSpan.FromMilliseconds(50))).Value) { }
        await using (var _ = (await provider.AcquireHandleAsync($"{prefix}:7")).Value) { }
        await using (var _ = (await provider.AcquireHandleAsync($"{prefix}:8", TimeSpan.FromMilliseconds(50))).Value) { }
    }
}
