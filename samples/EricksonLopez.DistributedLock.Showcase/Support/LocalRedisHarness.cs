// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Reflection;
using System.Threading.Tasks;
using StackExchange.Redis;

namespace EricksonLopez.DistributedLock.Showcase.Support;

public static class LocalRedisHarness
{
    public static IConnectionMultiplexer CreateMultiplexer()
    {
        var dbProxy = DispatchProxy.Create<IDatabase, InMemoryRedisDbProxy>();
        var muxProxy = DispatchProxy.Create<IConnectionMultiplexer, InMemoryMultiplexerProxy>();
        ((InMemoryMultiplexerProxy)(object)muxProxy).Database = dbProxy;
        return muxProxy;
    }

    private class InMemoryMultiplexerProxy : DispatchProxy
    {
        public IDatabase Database { get; set; } = null!;

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name == nameof(IConnectionMultiplexer.GetDatabase))
            {
                return Database;
            }

            if (targetMethod?.Name == nameof(IConnectionMultiplexer.IsConnected))
            {
                return true;
            }

            if (targetMethod?.Name is nameof(IDisposable.Dispose) or nameof(IAsyncDisposable.DisposeAsync))
            {
                return targetMethod.ReturnType == typeof(ValueTask) ? ValueTask.CompletedTask : null;
            }

            throw new NotSupportedException($"Showcase Redis stub does not implement {targetMethod?.Name}.");
        }
    }

    private class InMemoryRedisDbProxy : DispatchProxy
    {
        private readonly ConcurrentDictionary<string, string> _keys = new(StringComparer.Ordinal);

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name == nameof(IDatabaseAsync.StringSetAsync) && args is { Length: >= 2 })
            {
                var key = args[0]?.ToString() ?? string.Empty;
                var val = args[1]?.ToString() ?? string.Empty;
                var acquired = _keys.TryAdd(key, val);
                return Task.FromResult(acquired);
            }

            if (targetMethod?.Name == nameof(IDatabaseAsync.ScriptEvaluateAsync) && args is { Length: >= 3 })
            {
                var script = args[0]?.ToString() ?? string.Empty;
                var keys = args[1] as RedisKey[];
                var values = args[2] as RedisValue[];
                var key = keys is { Length: > 0 } ? keys[0].ToString() : string.Empty;
                var token = values is { Length: > 0 } ? values[0].ToString() : string.Empty;

                if (script.Contains("del", StringComparison.OrdinalIgnoreCase))
                {
                    var removed = _keys.TryGetValue(key, out var cur) && cur == token && _keys.TryRemove(key, out _);
                    return Task.FromResult(RedisResult.Create(removed ? 1 : 0));
                }

                if (script.Contains("pexpire", StringComparison.OrdinalIgnoreCase))
                {
                    var renewed = _keys.TryGetValue(key, out var cur) && cur == token;
                    return Task.FromResult(RedisResult.Create(renewed ? 1 : 0));
                }

                return Task.FromResult(RedisResult.Create(1));
            }

            throw new NotSupportedException($"Showcase Redis DB stub does not implement {targetMethod?.Name}.");
        }
    }
}
