// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;

namespace EricksonLopez.DistributedLock.Showcase.Support;

public sealed class LocalDbConnection : DbConnection
{
    private ConnectionState _state = ConnectionState.Closed;
    private string _connectionString = "Host=inmemory;Database=showcase_locks";
    private readonly Func<string, DbParameterCollection, object?>? _scalarHandler;
    private readonly Action<string, DbParameterCollection>? _nonQueryHandler;

    public LocalDbConnection(
        Func<string, DbParameterCollection, object?>? scalarHandler = null,
        Action<string, DbParameterCollection>? nonQueryHandler = null)
    {
        _scalarHandler = scalarHandler;
        _nonQueryHandler = nonQueryHandler;
    }

    [AllowNull]
    public override string ConnectionString
    {
        get => _connectionString;
        set => _connectionString = value ?? string.Empty;
    }

    public override string Database => "showcase_locks";
    public override string DataSource => "inmemory";
    public override string ServerVersion => "10.0.0";
    public override ConnectionState State => _state;

    public override void ChangeDatabase(string databaseName) { }
    public override void Close() => _state = ConnectionState.Closed;
    public override void Open() => _state = ConnectionState.Open;

    protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
        => new LocalDbTransaction(this, isolationLevel);

    protected override DbCommand CreateDbCommand()
        => new LocalDbCommand(this, _scalarHandler, _nonQueryHandler);

    private sealed class LocalDbTransaction : DbTransaction
    {
        private readonly LocalDbConnection _conn;
        private readonly IsolationLevel _level;
        private bool _completed;

        public LocalDbTransaction(LocalDbConnection conn, IsolationLevel level)
        {
            _conn = conn;
            _level = level;
        }

        public override IsolationLevel IsolationLevel => _level;
        protected override DbConnection? DbConnection => _completed ? null : _conn;
        public override void Commit() => _completed = true;
        public override void Rollback() => _completed = true;
    }

    private sealed class LocalDbCommand : DbCommand
    {
        private readonly LocalDbParameterCollection _parameters = new();
        private readonly Func<string, DbParameterCollection, object?>? _scalarHandler;
        private readonly Action<string, DbParameterCollection>? _nonQueryHandler;
        private DbConnection? _connection;

        public LocalDbCommand(
            DbConnection connection,
            Func<string, DbParameterCollection, object?>? scalarHandler,
            Action<string, DbParameterCollection>? nonQueryHandler)
        {
            _connection = connection;
            _scalarHandler = scalarHandler;
            _nonQueryHandler = nonQueryHandler;
        }

        [AllowNull]
        public override string CommandText { get; set; } = string.Empty;
        public override int CommandTimeout { get; set; } = 30;
        public override CommandType CommandType { get; set; } = CommandType.Text;
        public override bool DesignTimeVisible { get; set; }
        public override UpdateRowSource UpdatedRowSource { get; set; }
        protected override DbConnection? DbConnection { get => _connection; set => _connection = value; }
        protected override DbParameterCollection DbParameterCollection => _parameters;
        protected override DbTransaction? DbTransaction { get; set; }

        public override void Cancel() { }
        public override void Prepare() { }
        protected override DbParameter CreateDbParameter() => new LocalDbParameter();

        public override int ExecuteNonQuery()
        {
            _nonQueryHandler?.Invoke(CommandText, _parameters);
            ApplyDefaultOutputs();
            return 1;
        }

        public override object? ExecuteScalar()
        {
            if (_scalarHandler is not null)
            {
                return _scalarHandler(CommandText, _parameters);
            }

            ApplyDefaultOutputs();
            if (CommandText.Contains("pg_try_advisory", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            if (CommandText.Contains("pg_advisory_unlock", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            if (CommandText.Contains("sp_getapplock", StringComparison.OrdinalIgnoreCase))
            {
                return 0;
            }

            return 1;
        }

        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
            => throw new NotSupportedException("Data readers are not used by lock commands.");

        private void ApplyDefaultOutputs()
        {
            foreach (DbParameter p in _parameters)
            {
                if (p.Direction is ParameterDirection.Output or ParameterDirection.InputOutput)
                {
                    if (p.ParameterName.Contains("Handle", StringComparison.OrdinalIgnoreCase))
                    {
                        p.Value = "ORA_HANDLE_0001";
                    }
                    else
                    {
                        p.Value = 0;
                    }
                }
            }
        }
    }

    private sealed class LocalDbParameter : DbParameter
    {
        public override DbType DbType { get; set; }
        public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
        public override bool IsNullable { get; set; }
        [AllowNull]
        public override string ParameterName { get; set; } = string.Empty;
        [AllowNull]
        public override string SourceColumn { get; set; } = string.Empty;
        public override object? Value { get; set; }
        public override bool SourceColumnNullMapping { get; set; }
        public override int Size { get; set; }
        public override void ResetDbType() { }
    }

    private sealed class LocalDbParameterCollection : DbParameterCollection
    {
        private readonly List<DbParameter> _items = [];
        public override int Count => _items.Count;
        public override object SyncRoot => ((ICollection)_items).SyncRoot;
        public override int Add(object value) { _items.Add((DbParameter)value); return _items.Count - 1; }
        public override void AddRange(Array values) { foreach (var v in values) Add(v!); }
        public override void Clear() => _items.Clear();
        public override bool Contains(object value) => _items.Contains((DbParameter)value);
        public override bool Contains(string value) => IndexOf(value) >= 0;
        public override void CopyTo(Array array, int index) => ((ICollection)_items).CopyTo(array, index);
        public override IEnumerator GetEnumerator() => _items.GetEnumerator();
        public override int IndexOf(object value) => _items.IndexOf((DbParameter)value);
        public override int IndexOf(string parameterName) => _items.FindIndex(p => string.Equals(p.ParameterName, parameterName, StringComparison.OrdinalIgnoreCase));
        public override void Insert(int index, object value) => _items.Insert(index, (DbParameter)value);
        public override void Remove(object value) => _items.Remove((DbParameter)value);
        public override void RemoveAt(int index) => _items.RemoveAt(index);
        public override void RemoveAt(string parameterName) { var idx = IndexOf(parameterName); if (idx >= 0) _items.RemoveAt(idx); }
        protected override DbParameter GetParameter(int index) => _items[index];
        protected override DbParameter GetParameter(string parameterName) => _items[IndexOf(parameterName)];
        protected override void SetParameter(int index, DbParameter value) => _items[index] = value;
        protected override void SetParameter(string parameterName, DbParameter value) => _items[IndexOf(parameterName)] = value;
    }
}
