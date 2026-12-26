// Copyright © Erickson Lopez. MIT License.
#nullable enable
using System;
using System.Collections;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.DistributedLock.PostgreSql.Tests;

public sealed class FakeDbTransaction : DbTransaction
{
    private DbConnection? _connection;

    public FakeDbTransaction(DbConnection? connection, IsolationLevel isolationLevel = IsolationLevel.ReadCommitted)
    {
        _connection = connection;
        IsolationLevel = isolationLevel;
    }

    public bool IsCompleted { get; private set; }
    public override IsolationLevel IsolationLevel { get; }
    protected override DbConnection? DbConnection => _connection;

    public override void Commit()
    {
        IsCompleted = true;
        _connection = null;
    }

    public override void Rollback()
    {
        IsCompleted = true;
        _connection = null;
    }
}

