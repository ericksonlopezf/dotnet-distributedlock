// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data.Common;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.MariaDb;
using EricksonLopez.DistributedLock.MySql;
using EricksonLopez.DistributedLock.Oracle;
using EricksonLopez.DistributedLock.PostgreSql;
using EricksonLopez.DistributedLock.Redis;
using EricksonLopez.DistributedLock.Sqlite;
using EricksonLopez.DistributedLock.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using MySqlConnector;
using Oracle.ManagedDataAccess.Client;
using StackExchange.Redis;

if (args.Length >= 6 && string.Equals(args[0], "--sqlite-worker", StringComparison.Ordinal))
{
    var dbPath = args[1];
    var workerId = args[2];
    var resourceId = args[3];
    var iterations = int.Parse(args[4], CultureInfo.InvariantCulture);
    var outputJsonl = args[5];
    var connStr = $"Data Source={dbPath};Mode=ReadWriteCreate;Pooling=True";

    using var workerProvider = new SqliteDistributedLockProvider(
        () => new SqliteConnection(connStr),
        NullLogger<SqliteDistributedLockProvider>.Instance,
        new SqliteLockOptions
        {
            LockTtl = TimeSpan.FromSeconds(15),
            KeepaliveCadence = TimeSpan.FromSeconds(4),
            RetryInterval = TimeSpan.FromMilliseconds(10),
            MaxRetryInterval = TimeSpan.FromMilliseconds(60),
            BackoffJitter = true
        });

    using var writer = new StreamWriter(outputJsonl, append: false);
    var pid = Environment.ProcessId;
    for (var i = 0; i < iterations; i++)
    {
        var invokeTicks = DateTimeOffset.UtcNow.UtcTicks;
        var res = await workerProvider.TryAcquireHandleAsync(resourceId, TimeSpan.FromSeconds(10));
        if (res.IsSuccess)
        {
            var acquiredTicks = DateTimeOffset.UtcNow.UtcTicks;
            var token = res.Value.FencingToken ?? -1;
            await Task.Delay(8);
            var releaseInvokeTicks = DateTimeOffset.UtcNow.UtcTicks;
            await res.Value.DisposeAsync();
            var releasedTicks = DateTimeOffset.UtcNow.UtcTicks;
            await writer.WriteLineAsync(
                $"{{\"worker\":\"{workerId}\",\"pid\":{pid},\"iter\":{i},\"status\":\"acquired\",\"fencing_token\":{token},\"invoke_utc_ticks\":{invokeTicks},\"acquired_utc_ticks\":{acquiredTicks},\"release_start_utc_ticks\":{releaseInvokeTicks},\"released_utc_ticks\":{releasedTicks}}}");
        }
        else
        {
            var failedTicks = DateTimeOffset.UtcNow.UtcTicks;
            await writer.WriteLineAsync(
                $"{{\"worker\":\"{workerId}\",\"pid\":{pid},\"iter\":{i},\"status\":\"{res.Error.Code}\",\"fencing_token\":null,\"invoke_utc_ticks\":{invokeTicks},\"acquired_utc_ticks\":null,\"release_start_utc_ticks\":null,\"released_utc_ticks\":{failedTicks}}}");
        }
    }

    await writer.FlushAsync();
    return 0;
}

if (args.Length >= 4 && string.Equals(args[0], "--sqlite-crash-worker", StringComparison.Ordinal))
{
    var dbPath = args[1];
    var resourceId = args[2];
    var markerFile = args[3];
    var connStr = $"Data Source={dbPath};Mode=ReadWriteCreate;Pooling=False";

    var crashProvider = new SqliteDistributedLockProvider(
        () => new SqliteConnection(connStr),
        NullLogger<SqliteDistributedLockProvider>.Instance,
        new SqliteLockOptions
        {
            LockTtl = TimeSpan.FromMilliseconds(600),
            KeepaliveCadence = null
        });

    var res = await crashProvider.TryAcquireHandleAsync(resourceId);
    if (!res.IsSuccess)
    {
        return 2;
    }

    await File.WriteAllTextAsync(markerFile, $"{Environment.ProcessId}:{res.Value.FencingToken}");
    // Abrupt process exit WITHOUT disposing res.Value or crashProvider to simulate SIGKILL/crash
    Environment.Exit(0);
}

Console.WriteLine("==========================================================");
Console.WriteLine(" EricksonLopez.DistributedLock NativeAOT Test Suite       ");
Console.WriteLine("==========================================================");

int passedTests = 0;

void Assert([DoesNotReturnIf(false)] bool condition, string testName)
{
    if (!condition)
    {
        Console.ForegroundColor = ConsoleColor.Red;
        Console.WriteLine($"[FAIL] {testName}");
        Console.ResetColor();
        throw new InvalidOperationException($"Assertion failed for: {testName}");
    }

    passedTests++;
    Console.WriteLine($"[PASS] {testName}");
}

// 1. Error Domain, Metrics, Deterministic Hash & Attributes
Console.WriteLine("\n--- 1. DistributedLock Errors, Metrics & Attributes ---");

Assert(DistributedLockErrors.LockAlreadyHeld.Code == "DistributedLock.AlreadyHeld", "LockAlreadyHeld code matches");
Assert(DistributedLockErrors.Timeout.Code == "DistributedLock.Timeout", "Timeout code matches");
Assert(DistributedLockErrors.LockLost.Code == "DistributedLock.Lost", "LockLost code matches");
Assert(DistributedLockErrors.Canceled.Code == "DistributedLock.Canceled", "Canceled code matches");
Assert(DistributedLockErrors.DeadlockVictim.Code == "DistributedLock.DeadlockVictim", "DeadlockVictim code matches");

Assert(!DistributedLockMetrics.IncludeHighCardinalityTags, "Metrics bounded cardinality enabled by default");
DistributedLockMetrics.RecordAcquisition("aot:probe", "session", "acquired", "sqlite");
DistributedLockMetrics.RecordWaitDuration("aot:probe", "session", "acquired", 0.5, "sqlite");
DistributedLockMetrics.RecordHoldDuration("aot:probe", "session", 1.2, "sqlite");

var hashKey = DistributedLockExtensions.ComputeDeterministicLockId("orders:checkout:42");
Assert(hashKey == PostgresAdvisoryTransactionLock.ComputeLockKey("orders:checkout:42"),
    "PostgresAdvisoryTransactionLock.ComputeLockKey matches canonical SHA-256 LockId");

var attr = new DistributedLockAttribute("orders:{OrderId}")
{
    TimeoutSeconds = 15,
    Blocking = true
};
Assert(attr.ResourceKeyPattern == "orders:{OrderId}", "DistributedLockAttribute preserves resource key pattern");
Assert(attr.TimeoutSeconds == 15, "DistributedLockAttribute preserves timeout");
Assert(attr.Blocking, "DistributedLockAttribute preserves blocking flag");

// 2. Dialect Lock Options & Provider Instantiation (ILLink Full Rooting)
Console.WriteLine("\n--- 2. All 7 Dialect Options & Provider Graph Rooting ---");

var pgOpts = new PostgresLockOptions
{
    CommandTimeoutSeconds = 12,
    KeepaliveCadence = TimeSpan.FromSeconds(3),
    InitialPollingInterval = TimeSpan.FromMilliseconds(20)
};
pgOpts.Validate();
Assert(pgOpts.CommandTimeoutSeconds == 12, "PostgresLockOptions validated");

var sqlOpts = new SqlServerLockOptions
{
    CommandTimeoutSeconds = 25,
    KeepaliveCadence = TimeSpan.FromSeconds(5)
};
sqlOpts.Validate();
Assert(sqlOpts.CommandTimeoutSeconds == 25, "SqlServerLockOptions validated");

var mySqlOpts = new MySqlLockOptions
{
    CommandTimeoutSeconds = 20,
    KeepaliveCadence = TimeSpan.FromSeconds(5),
    DatabaseScope = "tenant_a"
};
mySqlOpts.Validate();
Assert(mySqlOpts.CommandTimeoutSeconds == 20, "MySqlLockOptions validated");

var mariaOpts = new MariaDbLockOptions
{
    CommandTimeoutSeconds = 20,
    KeepaliveCadence = TimeSpan.FromSeconds(5),
    DatabaseScope = "tenant_a"
};
mariaOpts.Validate();
Assert(mariaOpts.CommandTimeoutSeconds == 20, "MariaDbLockOptions validated");

var oraOpts = new OracleLockOptions
{
    CommandTimeoutSeconds = 30,
    KeepaliveCadence = TimeSpan.FromSeconds(6)
};
oraOpts.Validate();
Assert(oraOpts.CommandTimeoutSeconds == 30, "OracleLockOptions validated");

var sqliteOpts = new SqliteLockOptions
{
    CommandTimeoutSeconds = 10,
    RetryInterval = TimeSpan.FromMilliseconds(25),
    BackoffJitter = true
};
sqliteOpts.Validate();
Assert(sqliteOpts.CommandTimeoutSeconds == 10, "SqliteLockOptions validated");

var redisOpts = new RedisLockOptions
{
    KeyPrefix = "aot_lock:",
    DefaultExpiry = TimeSpan.FromSeconds(30),
    KeepaliveCadence = TimeSpan.FromSeconds(10)
};
redisOpts.Validate();
Assert(redisOpts.KeyPrefix == "aot_lock:", "RedisLockOptions validated");

// Instantiate all network providers so ILLink/ILC compiles every provider, handle, and transaction extension
var pgProvider = new PostgresDistributedLockProvider(
    () => new SqliteConnection("Data Source=:memory:"),
    NullLogger<PostgresDistributedLockProvider>.Instance,
    pgOpts);
var sqlProvider = new SqlServerDistributedLockProvider(
    () => new SqlConnection("Server=127.0.0.1;Database=aot;Encrypt=False"),
    NullLogger<SqlServerDistributedLockProvider>.Instance,
    sqlOpts);
var mySqlProvider = new MySqlDistributedLockProvider(
    () => new MySqlConnection("Server=127.0.0.1;Database=aot"),
    NullLogger<MySqlDistributedLockProvider>.Instance,
    mySqlOpts);
var mariaProvider = new MariaDbDistributedLockProvider(
    () => new MySqlConnection("Server=127.0.0.1;Database=aot"),
    NullLogger<MariaDbDistributedLockProvider>.Instance,
    mariaOpts);
var oraProvider = new OracleDistributedLockProvider(
    () => new OracleConnection("Data Source=127.0.0.1/FREEPDB1"),
    NullLogger<OracleDistributedLockProvider>.Instance,
    oraOpts);

Assert(pgProvider is IDistributedLockProvider, "PostgresDistributedLockProvider rooted");
Assert(sqlProvider is IDistributedLockProvider, "SqlServerDistributedLockProvider rooted");
Assert(mySqlProvider is IDistributedLockProvider, "MySqlDistributedLockProvider rooted");
Assert(mariaProvider is IDistributedLockProvider, "MariaDbDistributedLockProvider rooted");
Assert(oraProvider is IDistributedLockProvider, "OracleDistributedLockProvider rooted");

// Conditionally reachable live-network path ensures ILLink cannot trim async state machines or handles of any dialect
if (Environment.GetEnvironmentVariable("ELDL_AOT_EXERCISE_NETWORK_PROVIDERS") == "1")
{
    IDistributedLockProvider[] networkProviders = [pgProvider, sqlProvider, mySqlProvider, mariaProvider, oraProvider];
    foreach (var netProvider in networkProviders)
    {
        var netRes = await netProvider.TryAcquireHandleAsync("aot:net", TimeSpan.FromMilliseconds(50));
        if (netRes.IsSuccess)
        {
            await netRes.Value.DisposeAsync();
        }
    }

    using var pgConn = new SqliteConnection("Data Source=:memory:");
    await using var pgTx = await pgConn.BeginTransactionAsync();
    _ = await PostgresAdvisoryTransactionLock.TryAcquireAsync(pgConn, pgTx, "aot:tx");
    _ = await PostgresTransactionLockExtensions.TryAcquireInTransactionAsync(pgTx, "aot:tx", NullLogger.Instance);
    _ = await PostgresTransactionLockExtensions.AcquireInTransactionAsync(pgTx, "aot:tx", NullLogger.Instance);

    using var sqlConn = new SqlConnection("Server=127.0.0.1;Database=aot;Encrypt=False");
    await using var sqlTx = (SqlTransaction)await sqlConn.BeginTransactionAsync();
    _ = await SqlServerTransactionLockExtensions.TryAcquireInTransactionAsync(sqlTx, "aot:tx", NullLogger.Instance, sqlOpts);
    _ = await SqlServerTransactionLockExtensions.AcquireInTransactionAsync(sqlTx, "aot:tx", NullLogger.Instance, sqlOpts);

    using var myConn = new MySqlConnection("Server=127.0.0.1;Database=aot");
    await using var myTx = await myConn.BeginTransactionAsync();
    _ = await MySqlTransactionLockExtensions.TryAcquireInTransactionAsync(myTx, "aot:tx", NullLogger.Instance, mySqlOpts);
    _ = await MySqlTransactionLockExtensions.AcquireInTransactionAsync(myTx, "aot:tx", NullLogger.Instance, mySqlOpts);
    _ = await MariaDbTransactionLockExtensions.TryAcquireInTransactionAsync(myTx, "aot:tx", NullLogger.Instance, mariaOpts);
    _ = await MariaDbTransactionLockExtensions.AcquireInTransactionAsync(myTx, "aot:tx", NullLogger.Instance, mariaOpts);

    using var oraConn = new OracleConnection("Data Source=127.0.0.1/FREEPDB1");
    await using var oraTx = (OracleTransaction)await oraConn.BeginTransactionAsync();
    _ = await OracleTransactionLockExtensions.TryAcquireInTransactionAsync(oraTx, "aot:tx", NullLogger.Instance);
    _ = await OracleTransactionLockExtensions.AcquireInTransactionAsync(oraTx, "aot:tx", NullLogger.Instance);

    using var mux = await ConnectionMultiplexer.ConnectAsync("127.0.0.1:6379,abortConnect=false");
    var redisProvider = new RedisDistributedLockProvider(mux, NullLogger<RedisDistributedLockProvider>.Instance, redisOpts);
    var redisRes = await redisProvider.TryAcquireHandleAsync("aot:redis", TimeSpan.FromMilliseconds(50));
    if (redisRes.IsSuccess)
    {
        await redisRes.Value.DisposeAsync();
    }
}

// 3. Physical SQLite Distributed Lock, Fencing, Composite & Transaction
Console.WriteLine("\n--- 3. Physical SqliteDistributedLock Execution ---");

using var masterConn = new SqliteConnection("Data Source=aot_lock_db;Mode=Memory;Cache=Shared");
masterConn.Open();

Func<DbConnection> connectionFactory = () =>
{
    var conn = new SqliteConnection("Data Source=aot_lock_db;Mode=Memory;Cache=Shared");
    conn.Open();
    return conn;
};

using var provider = new SqliteDistributedLockProvider(
    connectionFactory,
    NullLogger<SqliteDistributedLockProvider>.Instance,
    sqliteOpts);

// 3a. Successful lock acquisition & monotonic fencing token
Console.WriteLine("Acquiring SQLite distributed lock...");
var acquireResult = await provider.AcquireHandleAsync("test_aot_resource");
Assert(acquireResult.IsSuccess, "AcquireHandleAsync returned success");

var handle = acquireResult.Value;
Assert(handle is not null, "Handle is not null");
Assert(handle.ResourceId == "test_aot_resource", "Handle resource name matches");
Assert(handle.FencingToken is > 0, "Handle emits positive monotonic FencingToken");
var firstFencingToken = handle.FencingToken!.Value;

// 3b. Concurrent lock acquisition should detect conflict / timeout
Console.WriteLine("Testing concurrent conflict detection...");
var immediateConflict = await provider.TryAcquireHandleAsync("test_aot_resource");
Assert(immediateConflict.IsFailure && immediateConflict.Error.Code == DistributedLockErrors.LockAlreadyHeld.Code,
    "Immediate TryAcquireHandleAsync returns LockAlreadyHeld");

var timedConflict = await provider.TryAcquireHandleAsync("test_aot_resource", TimeSpan.FromMilliseconds(60));
Assert(timedConflict.IsFailure && timedConflict.Error.Code == DistributedLockErrors.Timeout.Code,
    "Bounded TryAcquireHandleAsync returns Timeout");

// 3c. Release lock via DisposeAsync
Console.WriteLine("Releasing SQLite distributed lock...");
await handle.DisposeAsync();
Assert(true, "Handle disposed without error");

// 3d. Re-acquire lock to confirm clean release and strictly increasing FencingToken
Console.WriteLine("Re-acquiring lock after release...");
var reacquireResult = await provider.AcquireHandleAsync("test_aot_resource");
Assert(reacquireResult.IsSuccess, "Re-acquisition succeeds following clean release");
Assert(reacquireResult.Value.FencingToken > firstFencingToken, "FencingToken strictly increases across acquisitions");
await reacquireResult.Value.DisposeAsync();

// 3e. Multi-resource AcquireAllAsync & CompositeDistributedLockHandle escaping
var multiResult = await provider.AcquireAllAsync(["res:two", "res+one"], TimeSpan.FromSeconds(2));
Assert(multiResult.IsSuccess, "AcquireAllAsync acquires multiple sorted locks under NativeAOT");
Assert(multiResult.Value.ResourceId == @"res\+one+res:two", "CompositeDistributedLockHandle escapes delimiter collision");
await multiResult.Value.DisposeAsync();

// 3f. ExecuteWithLockAsync & Transaction-scoped SQLite lock
var execValue = await provider.ExecuteWithLockAsync(
    "aot:exec-guarded",
    TimeSpan.FromSeconds(2),
    static _ => Task.FromResult(42));
Assert(execValue.IsSuccess && execValue.Value == 42, "ExecuteWithLockAsync executes guarded delegate");

await using (var txConn = new SqliteConnection("Data Source=aot_lock_db;Mode=Memory;Cache=Shared"))
{
    await txConn.OpenAsync();
    await using var sqliteTx = (SqliteTransaction)await txConn.BeginTransactionAsync();
    var txLock = await SqliteTransactionLockExtensions.TryAcquireInTransactionAsync((System.Data.IDbTransaction)sqliteTx, "aot:sqlite-tx", NullLogger.Instance);
    Assert(txLock.IsSuccess && txLock.Value.FencingToken > firstFencingToken, "SqliteTransactionLockExtensions emits FencingToken");
    await sqliteTx.CommitAsync();
    await txLock.Value.DisposeAsync();
}

Console.WriteLine("\n==========================================================");
Console.WriteLine($" All {passedTests} NativeAOT Tests PASSED Successfully!   ");
Console.WriteLine("==========================================================");
return 0;
