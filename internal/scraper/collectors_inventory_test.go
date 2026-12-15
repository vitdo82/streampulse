// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package scraper

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/pulsedev/streampulse/internal/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeConfigClient struct {
	*fakeClient
	configs    map[string]map[string]string
	configsErr error
}

func (f *fakeConfigClient) DescribeConfigs(context.Context, []kafka.DescribeConfigResource) (map[string]map[string]string, error) {
	return f.configs, f.configsErr
}

func TestTopicCollectorInventoryMetrics(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	base := &fakeClient{
		topics:  []kafka.TopicInfo{{Name: "orders", Partitions: 2, ReplicationFactor: 3, ISRShrinkCount: 1}},
		offsets: map[string]map[int]int64{"orders": {0: 3, 1: 2}},
	}
	client := &fakeConfigClient{
		fakeClient: base,
		configs: map[string]map[string]string{"orders": {
			"retention.ms":        "604800000",
			"retention.bytes":     "-1",
			"cleanup.policy":      "delete",
			"min.insync.replicas": "2",
		}},
	}
	c := newTopicCollector(client, testClusterID, 5*time.Second)
	metrics, err := c.Collect(context.Background(), now)
	require.NoError(t, err)

	got := map[string]storageMetric{}
	for _, m := range metrics {
		got[m.Metric] = storageMetric{value: m.Value, tags: m.Tags, ts: m.TS}
	}
	// use a local alias to keep assertions compact
	assert.Equal(t, 3.0, got[MetricTopicReplicationFactor].value)
	assert.Equal(t, 1.0, got[MetricTopicISRShrinkCount].value)
	assert.Equal(t, 500.0, got[MetricTopicSizeBytes].value)
	assert.Equal(t, "delete", got[MetricTopicConfigs].tags["cleanup.policy"])
	assert.Equal(t, "604800000", got[MetricTopicConfigs].tags["retention.ms"])
	assert.Equal(t, now, got[MetricTopicConfigs].ts)
}

func TestTopicCollectorConfigErrorKeepsMetrics(t *testing.T) {
	base := &fakeClient{
		topics:  []kafka.TopicInfo{{Name: "orders", Partitions: 1}},
		offsets: map[string]map[int]int64{"orders": {0: 1}},
	}
	client := &fakeConfigClient{fakeClient: base, configsErr: errors.New("denied")}
	c := newTopicCollector(client, testClusterID, 5*time.Second)
	metrics, err := c.Collect(context.Background(), time.Now())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "denied")
	assert.NotEmpty(t, metrics)
}

type storageMetric struct {
	value float64
	tags  map[string]string
	ts    time.Time
}
