// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package tui

import (
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/pulsedev/streampulse/internal/inventory"
	"github.com/pulsedev/streampulse/internal/scraper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTopicDetailOpenAndRender(t *testing.T) {
	m := NewModelWithStore(nil)
	m.width = 120
	m.height = 40
	m.ready = true
	m.activeTab = 1
	m.topics = []TopicRow{{Name: "orders", Partitions: 6}}
	m.topicDetails = map[string]inventory.TopicDetail{
		"orders": {
			Name:              "orders",
			Partitions:        6,
			ReplicationFactor: 3,
			ISRShrinkCount:    1,
			SizeBytes:         2048,
			MessageCount:      1234,
			RetentionMS:       604800000,
			RetentionBytes:    -1,
			CleanupPolicy:     "delete",
			MinInsyncReplicas: 2,
			SampleTime:        time.Now().UTC(),
		},
	}
	m.buildTables()

	tm, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'d'}})
	m = tm.(*Model)
	require.Equal(t, "topic", m.detailKind)
	assert.Equal(t, "orders", m.detailKey)

	view := m.View()
	for _, want := range []string{
		"TOPIC DETAIL", "orders", "Partitions: 6", "Replication factor: 3",
		"ISR shrink count: 1", "Message count: 1234", "retention.ms: 604800000",
		"retention.bytes: -1", "cleanup.policy: delete", "min.insync.replicas: 2",
		"Sample:", "esc: back",
	} {
		assert.Contains(t, view, want)
	}

	tm, _ = m.Update(tea.KeyMsg{Type: tea.KeyEsc})
	m = tm.(*Model)
	assert.Empty(t, m.detailKind, "esc closes detail")
}

func TestTopicDetailMarksStale(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	m := NewModelWithStore(nil)
	m.now = func() time.Time { return now }
	m.sampleInterval = 5 * time.Second
	m.topicDetails = map[string]inventory.TopicDetail{
		"orders": {Name: "orders", SampleTime: now.Add(-20 * time.Second)},
	}
	m.detailKind = "topic"
	m.detailKey = "orders"

	content := m.detailContent()
	assert.Contains(t, content, "STALE")
	assert.Contains(t, content, "3× interval")
}

func TestBrokerDetailOpenAndRender(t *testing.T) {
	m := NewModelWithStore(nil)
	m.activeTab = 0
	m.brokers = []BrokerRow{{ID: "localhost:9093"}}
	free := int64(4096)
	m.brokerDetails = map[string]inventory.BrokerDetail{
		"localhost:9093": {
			ID: 1, Host: "localhost", Port: 9093, Rack: "rack-a", Controller: true,
			LeaderPartitions: 4, ReplicaPartitions: 8, DiskFreeBytes: &free,
			SampleTime: time.Now().UTC(),
		},
	}
	m.buildTables()

	tm, _ := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'d'}})
	m = tm.(*Model)
	require.Equal(t, "broker", m.detailKind)
	content := m.detailContent()
	for _, want := range []string{
		"ID: 1", "Host: localhost", "Rack: rack-a", "Controller: yes",
		"Leader partitions: 4", "Replica partitions: 8", "Disk free: 4.0 KiB",
	} {
		assert.Contains(t, content, want)
	}
}

func TestTopicDetailsFromStore(t *testing.T) {
	ts := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	latest := map[string]map[string]float64{
		scraper.MetricTopicPartitionCount:    {"orders": 6},
		scraper.MetricTopicReplicationFactor: {"orders": 3},
		scraper.MetricTopicISRShrinkCount:    {"orders": 1},
		scraper.MetricTopicMessages:          {"orders": 42},
		scraper.MetricTopicSizeBytes:         {"orders": 4200},
	}
	sampleTS := map[string]map[string]time.Time{
		scraper.MetricTopicPartitionCount: {"orders": ts},
	}
	tags := map[string]map[string]map[string]string{
		scraper.MetricTopicConfigs: {"orders": {
			inventory.ConfigRetentionMS:       "1000",
			inventory.ConfigRetentionBytes:    "-1",
			inventory.ConfigCleanupPolicy:     "compact",
			inventory.ConfigMinInsyncReplicas: "2",
		}},
	}
	details := topicDetailsFromStore(latest, sampleTS, tags)
	require.Contains(t, details, "orders")
	d := details["orders"]
	assert.Equal(t, 6, d.Partitions)
	assert.Equal(t, 3, d.ReplicationFactor)
	assert.Equal(t, 1, d.ISRShrinkCount)
	assert.Equal(t, int64(42), d.MessageCount)
	assert.Equal(t, int64(4200), d.SizeBytes)
	assert.Equal(t, int64(1000), d.RetentionMS)
	assert.Equal(t, "compact", d.CleanupPolicy)
	assert.Equal(t, 2, d.MinInsyncReplicas)
	assert.Equal(t, ts, d.SampleTime)
}

func TestBrokerDetailsFromStore(t *testing.T) {
	ts := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	latest := map[string]map[string]float64{
		scraper.MetricBrokerLeaderPartitions:  {"localhost:9093": 4},
		scraper.MetricBrokerReplicaPartitions: {"localhost:9093": 8},
		scraper.MetricBrokerController:        {"localhost:9093": 1},
	}
	sampleTS := map[string]map[string]time.Time{
		scraper.MetricBrokerLeaderPartitions: {"localhost:9093": ts},
	}
	tags := map[string]map[string]map[string]string{
		scraper.MetricBrokerInfo: {"localhost:9093": {"id": "1", "host": "localhost", "rack": "rack-a"}},
	}
	details := brokerDetailsFromStore(latest, sampleTS, tags)
	require.Contains(t, details, "localhost:9093")
	d := details["localhost:9093"]
	assert.Equal(t, 1, d.ID)
	assert.Equal(t, "localhost", d.Host)
	assert.Equal(t, 9093, d.Port)
	assert.Equal(t, "rack-a", d.Rack)
	assert.True(t, d.Controller)
	assert.Equal(t, 4, d.LeaderPartitions)
	assert.Equal(t, 8, d.ReplicaPartitions)
	assert.Nil(t, d.DiskFreeBytes)
	assert.Equal(t, ts, d.SampleTime)
}
