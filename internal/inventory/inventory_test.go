// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package inventory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/pulsedev/streampulse/internal/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeClient struct {
	cluster    *kafka.ClusterInfo
	topics     []kafka.TopicInfo
	offsets    map[string]map[int]int64
	configs    map[string]map[string]string
	configsErr error
	clusterErr error
	topicsErr  error
	offsetsErr error
}

func (f *fakeClient) DescribeCluster(context.Context) (*kafka.ClusterInfo, error) {
	if f.clusterErr != nil {
		return nil, f.clusterErr
	}
	return f.cluster, nil
}

func (f *fakeClient) ListTopics(context.Context) ([]kafka.TopicInfo, error) {
	if f.topicsErr != nil {
		return nil, f.topicsErr
	}
	return f.topics, nil
}

func (f *fakeClient) TopicOffsets(context.Context) (map[string]map[int]int64, error) {
	if f.offsetsErr != nil {
		return nil, f.offsetsErr
	}
	return f.offsets, nil
}

func (f *fakeClient) DescribeConfigs(context.Context, []kafka.DescribeConfigResource) (map[string]map[string]string, error) {
	if f.configsErr != nil {
		return nil, f.configsErr
	}
	return f.configs, nil
}

func TestTopicDetails(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	client := &fakeClient{
		topics: []kafka.TopicInfo{
			{Name: "payments", Partitions: 3, ReplicationFactor: 2, ISRShrinkCount: 1},
			{Name: "orders", Partitions: 6, ReplicationFactor: 3, ISRShrinkCount: 0},
		},
		offsets: map[string]map[int]int64{
			"orders":   {0: 100, 1: 200},
			"payments": {0: -1, 1: 50},
		},
		configs: map[string]map[string]string{
			"orders": {
				ConfigRetentionMS:       "604800000",
				ConfigRetentionBytes:    "-1",
				ConfigCleanupPolicy:     "delete",
				ConfigMinInsyncReplicas: "2",
			},
			"payments": {
				ConfigRetentionMS:       "3600000",
				ConfigRetentionBytes:    "1024",
				ConfigCleanupPolicy:     "compact,delete",
				ConfigMinInsyncReplicas: "1",
			},
		},
	}

	details, err := TopicDetails(context.Background(), client, now)
	require.NoError(t, err)
	require.Len(t, details, 2)

	assert.Equal(t, "orders", details[0].Name)
	assert.Equal(t, 6, details[0].Partitions)
	assert.Equal(t, 3, details[0].ReplicationFactor)
	assert.Equal(t, 0, details[0].ISRShrinkCount)
	assert.Equal(t, int64(300), details[0].MessageCount)
	assert.Equal(t, int64(300*avgMessageSize), details[0].SizeBytes)
	assert.Equal(t, int64(604800000), details[0].RetentionMS)
	assert.Equal(t, int64(-1), details[0].RetentionBytes)
	assert.Equal(t, "delete", details[0].CleanupPolicy)
	assert.Equal(t, 2, details[0].MinInsyncReplicas)
	assert.Equal(t, now, details[0].SampleTime)

	assert.Equal(t, "payments", details[1].Name)
	assert.Equal(t, 1, details[1].ISRShrinkCount)
	assert.Equal(t, int64(50), details[1].MessageCount, "negative offsets are ignored")
	assert.Equal(t, "compact,delete", details[1].CleanupPolicy)
}

func TestTopicDetailsConfigErrorKeepsMetadata(t *testing.T) {
	client := &fakeClient{
		topics:     []kafka.TopicInfo{{Name: "orders", Partitions: 1, ReplicationFactor: 1}},
		configsErr: errors.New("acl denied"),
	}
	details, err := TopicDetails(context.Background(), client, time.Now())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "describe configs")
	require.Len(t, details, 1)
	assert.Equal(t, "orders", details[0].Name)
}

func TestTopicDetailsListError(t *testing.T) {
	client := &fakeClient{topicsErr: errors.New("down")}
	_, err := TopicDetails(context.Background(), client, time.Now())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "list topics")
}

func TestBrokerDetails(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	client := &fakeClient{cluster: &kafka.ClusterInfo{
		ControllerID: 2,
		Brokers: []kafka.BrokerInfo{
			{Host: "b2", Port: 9093, ID: 2, Rack: "rack-b", LeaderPartitions: 4, ReplicaPartitions: 8},
			{Host: "b1", Port: 9092, ID: 1, Rack: "rack-a", LeaderPartitions: 2, ReplicaPartitions: 8},
		},
	}}
	details, err := BrokerDetails(context.Background(), client, now)
	require.NoError(t, err)
	require.Len(t, details, 2)

	assert.Equal(t, 1, details[0].ID, "brokers are sorted by id")
	assert.Equal(t, "b1", details[0].Host)
	assert.Equal(t, "rack-a", details[0].Rack)
	assert.False(t, details[0].Controller)
	assert.Equal(t, 2, details[0].LeaderPartitions)
	assert.Equal(t, 8, details[0].ReplicaPartitions)
	assert.Nil(t, details[0].DiskFreeBytes)
	assert.Equal(t, now, details[0].SampleTime)

	assert.True(t, details[1].Controller)
}

func TestBrokerDetailsError(t *testing.T) {
	client := &fakeClient{clusterErr: errors.New("offline")}
	_, err := BrokerDetails(context.Background(), client, time.Now())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "describe cluster")
}

func TestIsStale(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	interval := 5 * time.Second
	assert.False(t, IsStale(now.Add(-15*time.Second), now, interval), "exactly 3x is not stale")
	assert.True(t, IsStale(now.Add(-15*time.Second-time.Millisecond), now, interval), "older than 3x is stale")
	assert.False(t, IsStale(time.Time{}, now, interval))
	assert.False(t, IsStale(now, now, 0))
}

func TestStaleMarkers(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	fresh := now.Add(-2 * time.Second)
	old := now.Add(-20 * time.Second)
	topics := []TopicDetail{{SampleTime: fresh}, {SampleTime: old}}
	StaleTopics(topics, now, 5*time.Second)
	assert.False(t, topics[0].Stale)
	assert.True(t, topics[1].Stale)

	brokers := []BrokerDetail{{SampleTime: fresh}, {SampleTime: old}}
	StaleBrokers(brokers, now, 5*time.Second)
	assert.False(t, brokers[0].Stale)
	assert.True(t, brokers[1].Stale)
}
