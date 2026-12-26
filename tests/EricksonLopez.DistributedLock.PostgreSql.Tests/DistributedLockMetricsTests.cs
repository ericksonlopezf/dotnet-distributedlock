// Copyright © Erickson Lopez. MIT License.
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using EricksonLopez.DistributedLock.Abstractions;
using FluentAssertions;
using Xunit;

namespace EricksonLopez.DistributedLock.PostgreSql.Tests;

[Collection("NonParallelMetricsCollection")]
public sealed class DistributedLockMetricsTests
{
    [Fact]
    public void Metrics_DefaultScenario_HaveValidMeterNameAndVersion()
    {
        DistributedLockMetrics.MeterName.Should().Be("EricksonLopez.DistributedLock");
        DistributedLockMetrics.MeterVersion.Should().Be("1.0.0");
    }

    [Fact]
    public void DefaultBoundedCardinality_OmitsHighCardinalityResourceIdAndLockId_AndIncludesProviderTag()
    {
        var originalSetting = DistributedLockMetrics.IncludeHighCardinalityTags;
        DistributedLockMetrics.IncludeHighCardinalityTags = false;
        try
        {
            using var listener = new MeterListener();
            var capturedLong = new ConcurrentBag<(string Instrument, long Measurement, Dictionary<string, object?> Tags)>();
            var capturedDouble = new ConcurrentBag<(string Instrument, double Measurement, Dictionary<string, object?> Tags)>();

            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == DistributedLockMetrics.MeterName)
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };

            listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
            {
                var dict = new Dictionary<string, object?>();
                foreach (var tag in tags)
                {
                    dict[tag.Key] = tag.Value;
                }

                capturedLong.Add((instrument.Name, measurement, dict));
            });

            listener.SetMeasurementEventCallback<double>((instrument, measurement, tags, _) =>
            {
                var dict = new Dictionary<string, object?>();
                foreach (var tag in tags)
                {
                    dict[tag.Key] = tag.Value;
                }

                capturedDouble.Add((instrument.Name, measurement, dict));
            });

            listener.Start();

            DistributedLockMetrics.RecordAcquisition("bounded-order-1", "session", "acquired", "postgresql_bounded_probe");
            DistributedLockMetrics.RecordWaitDuration("bounded-order-1", "session", "acquired", 12.5, "postgresql_bounded_probe");
            DistributedLockMetrics.RecordHoldDuration("bounded-order-1", "session", 88.0, "postgresql_bounded_probe");
            DistributedLockMetrics.RecordLockLost("bounded-order-1", 777L, "postgresql_bounded_probe");

            var acq = capturedLong.Should().Contain(c => c.Instrument == "distributed_lock.acquisitions" && (string?)c.Tags.GetValueOrDefault("provider") == "postgresql_bounded_probe").Which;
            acq.Tags.Should().NotContainKey("resource_id");
            acq.Tags["lock_type"].Should().Be("session");
            acq.Tags["status"].Should().Be("acquired");

            var wait = capturedDouble.Should().Contain(c => c.Instrument == "distributed_lock.wait_duration" && (string?)c.Tags.GetValueOrDefault("provider") == "postgresql_bounded_probe").Which;
            wait.Tags.Should().NotContainKey("resource_id");

            var hold = capturedDouble.Should().Contain(c => c.Instrument == "distributed_lock.hold_duration" && (string?)c.Tags.GetValueOrDefault("provider") == "postgresql_bounded_probe").Which;
            hold.Tags.Should().NotContainKey("resource_id");

            var lost = capturedLong.Should().Contain(c => c.Instrument == "distributed_lock.lost" && (string?)c.Tags.GetValueOrDefault("provider") == "postgresql_bounded_probe").Which;
            lost.Tags.Should().NotContainKey("resource_id");
            lost.Tags.Should().NotContainKey("lock_id");
        }
        finally
        {
            DistributedLockMetrics.IncludeHighCardinalityTags = originalSetting;
        }
    }

    [Fact]
    public void RecordAcquisition_WhenHighCardinalityOptInEnabled_RecordsCounterWithResourceTags()
    {
        var originalSetting = DistributedLockMetrics.IncludeHighCardinalityTags;
        DistributedLockMetrics.IncludeHighCardinalityTags = true;
        try
        {
            using var listener = new MeterListener();
            var captured = new ConcurrentBag<(string Instrument, long Measurement, Dictionary<string, object?> Tags)>();

            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == DistributedLockMetrics.MeterName)
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };

            listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
            {
                var dict = new Dictionary<string, object?>();
                foreach (var tag in tags)
                {
                    dict[tag.Key] = tag.Value;
                }

                captured.Add((instrument.Name, measurement, dict));
            });

            listener.Start();

            DistributedLockMetrics.RecordAcquisition("metrics-order-100", "session", "acquired");

            var record = captured.Should().Contain(c => c.Instrument == "distributed_lock.acquisitions" && (string?)c.Tags.GetValueOrDefault("resource_id") == "metrics-order-100").Which;
            record.Measurement.Should().Be(1);
            record.Tags["lock_type"].Should().Be("session");
            record.Tags["status"].Should().Be("acquired");
        }
        finally
        {
            DistributedLockMetrics.IncludeHighCardinalityTags = originalSetting;
        }
    }

    [Fact]
    public void RecordWaitDuration_WhenHighCardinalityOptInEnabled_RecordsHistogramWithCorrectTags()
    {
        var originalSetting = DistributedLockMetrics.IncludeHighCardinalityTags;
        DistributedLockMetrics.IncludeHighCardinalityTags = true;
        try
        {
            using var listener = new MeterListener();
            var captured = new ConcurrentBag<(string Instrument, double Measurement, Dictionary<string, object?> Tags)>();

            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == DistributedLockMetrics.MeterName)
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };

            listener.SetMeasurementEventCallback<double>((instrument, measurement, tags, _) =>
            {
                var dict = new Dictionary<string, object?>();
                foreach (var tag in tags)
                {
                    dict[tag.Key] = tag.Value;
                }

                captured.Add((instrument.Name, measurement, dict));
            });

            listener.Start();

            DistributedLockMetrics.RecordWaitDuration("metrics-order-200", "transaction", "timeout", 45.5);

            var record = captured.Should().Contain(c => c.Instrument == "distributed_lock.wait_duration" && (string?)c.Tags.GetValueOrDefault("resource_id") == "metrics-order-200").Which;
            record.Measurement.Should().Be(45.5);
            record.Tags["lock_type"].Should().Be("transaction");
            record.Tags["status"].Should().Be("timeout");
        }
        finally
        {
            DistributedLockMetrics.IncludeHighCardinalityTags = originalSetting;
        }
    }

    [Fact]
    public void RecordHoldDuration_WhenHighCardinalityOptInEnabled_RecordsHistogramWithCorrectTags()
    {
        var originalSetting = DistributedLockMetrics.IncludeHighCardinalityTags;
        DistributedLockMetrics.IncludeHighCardinalityTags = true;
        try
        {
            using var listener = new MeterListener();
            var captured = new ConcurrentBag<(string Instrument, double Measurement, Dictionary<string, object?> Tags)>();

            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == DistributedLockMetrics.MeterName)
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };

            listener.SetMeasurementEventCallback<double>((instrument, measurement, tags, _) =>
            {
                var dict = new Dictionary<string, object?>();
                foreach (var tag in tags)
                {
                    dict[tag.Key] = tag.Value;
                }

                captured.Add((instrument.Name, measurement, dict));
            });

            listener.Start();

            DistributedLockMetrics.RecordHoldDuration("metrics-order-300", "session", 120.0);

            var record = captured.Should().Contain(c => c.Instrument == "distributed_lock.hold_duration" && (string?)c.Tags.GetValueOrDefault("resource_id") == "metrics-order-300").Which;
            record.Measurement.Should().Be(120.0);
            record.Tags["lock_type"].Should().Be("session");
        }
        finally
        {
            DistributedLockMetrics.IncludeHighCardinalityTags = originalSetting;
        }
    }

    [Fact]
    public void RecordLockLost_WhenHighCardinalityOptInEnabled_RecordsCounterWithCorrectTags()
    {
        var originalSetting = DistributedLockMetrics.IncludeHighCardinalityTags;
        DistributedLockMetrics.IncludeHighCardinalityTags = true;
        try
        {
            using var listener = new MeterListener();
            var captured = new ConcurrentBag<(string Instrument, long Measurement, Dictionary<string, object?> Tags)>();

            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == DistributedLockMetrics.MeterName)
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };

            listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
            {
                var dict = new Dictionary<string, object?>();
                foreach (var tag in tags)
                {
                    dict[tag.Key] = tag.Value;
                }

                captured.Add((instrument.Name, measurement, dict));
            });

            listener.Start();

            DistributedLockMetrics.RecordLockLost("metrics-order-400", 99999);

            var record = captured.Should().Contain(c => c.Instrument == "distributed_lock.lost" && (string?)c.Tags.GetValueOrDefault("resource_id") == "metrics-order-400").Which;
            record.Measurement.Should().Be(1);
            record.Tags["lock_id"].Should().Be(99999L);
        }
        finally
        {
            DistributedLockMetrics.IncludeHighCardinalityTags = originalSetting;
        }
    }
}
