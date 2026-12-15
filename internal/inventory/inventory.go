// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

// Package inventory builds the shared topic and broker detail views used by
// the CLI commands and the TUI.
package inventory

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pulsedev/streampulse/internal/kafka"
)

const (
	// ConfigRetentionMS is the topic retention time config key.
	ConfigRetentionMS = "retention.ms"
	// ConfigRetentionBytes is the topic retention size config key.
	ConfigRetentionBytes = "retention.bytes"
	// ConfigCleanupPolicy is the topic cleanup policy config key.
	ConfigCleanupPolicy = "cleanup.policy"
	// ConfigMinInsyncReplicas is the topic min ISR config key.
	ConfigMinInsyncReplicas = "min.insync.replicas"

	// avgMessageSize mirrors the scraper estimate used for topic size because
	// Kafka does not expose per-topic byte totals over the metadata API.
	avgMessageSize = 100
)

// TopicConfigNames lists the topic configs included in detail views.
var TopicConfigNames = []string{
	ConfigRetentionMS,
	ConfigRetentionBytes,
	ConfigCleanupPolicy,
	ConfigMinInsyncReplicas,
}

// Client is the subset of the kafka client needed to build inventory details.
type Client interface {
	DescribeCluster(ctx context.Context) (*kafka.ClusterInfo, error)
	ListTopics(ctx context.Context) ([]kafka.TopicInfo, error)
	TopicOffsets(ctx context.Context) (map[string]map[int]int64, error)
	DescribeConfigs(ctx context.Context, resources []kafka.DescribeConfigResource) (map[string]map[string]string, error)
}

// TopicDetail is one topic's inventory record, shared by the TUI and the
// `topics --json` surface.
type TopicDetail struct {
	Name              string    `json:"name"`
	Partitions        int       `json:"partitions"`
	ReplicationFactor int       `json:"replication_factor"`
	ISRShrinkCount    int       `json:"isr_shrink_count"`
	SizeBytes         int64     `json:"size_bytes"`
	MessageCount      int64     `json:"message_count"`
	RetentionMS       int64     `json:"retention_ms"`
	RetentionBytes    int64     `json:"retention_bytes"`
	CleanupPolicy     string    `json:"cleanup_policy"`
	MinInsyncReplicas int       `json:"min_insync_replicas"`
	SampleTime        time.Time `json:"sample_time"`
	Stale             bool      `json:"stale"`
}

// BrokerDetail is one broker's inventory record, shared by the TUI and the
// `brokers --json` surface.
type BrokerDetail struct {
	ID                int       `json:"id"`
	Host              string    `json:"host"`
	Port              int       `json:"port"`
	Rack              string    `json:"rack"`
	Controller        bool      `json:"controller"`
	LeaderPartitions  int       `json:"leader_partitions"`
	ReplicaPartitions int       `json:"replica_partitions"`
	DiskFreeBytes     *int64    `json:"disk_free_bytes"`
	SampleTime        time.Time `json:"sample_time"`
	Stale             bool      `json:"stale"`
}

// IsStale reports whether a sample is older than 3x the scrape interval.
func IsStale(sampleTime, now time.Time, interval time.Duration) bool {
	if sampleTime.IsZero() || interval <= 0 {
		return false
	}
	return now.Sub(sampleTime) > 3*interval
}

// TopicDetails collects the full inventory record of every non-internal topic.
// A config fetch failure keeps the metadata details and returns the error.
func TopicDetails(ctx context.Context, client Client, now time.Time) ([]TopicDetail, error) {
	topics, err := client.ListTopics(ctx)
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}
	offsets, err := client.TopicOffsets(ctx)
	if err != nil {
		return nil, fmt.Errorf("topic offsets: %w", err)
	}

	resources := make([]kafka.DescribeConfigResource, len(topics))
	for i, t := range topics {
		resources[i] = kafka.DescribeConfigResource{
			Type:        "topic",
			Name:        t.Name,
			ConfigNames: TopicConfigNames,
		}
	}
	configs, cfgErr := client.DescribeConfigs(ctx, resources)
	if cfgErr != nil {
		configs = map[string]map[string]string{}
		cfgErr = fmt.Errorf("describe configs: %w", cfgErr)
	}

	details := make([]TopicDetail, 0, len(topics))
	for _, t := range topics {
		messages := int64(0)
		for _, off := range offsets[t.Name] {
			if off > 0 {
				messages += off
			}
		}
		cfg := configs[t.Name]
		detail := TopicDetail{
			Name:              t.Name,
			Partitions:        t.Partitions,
			ReplicationFactor: t.ReplicationFactor,
			ISRShrinkCount:    t.ISRShrinkCount,
			SizeBytes:         messages * avgMessageSize,
			MessageCount:      messages,
			RetentionMS:       parseInt64(cfg[ConfigRetentionMS]),
			RetentionBytes:    parseInt64(cfg[ConfigRetentionBytes]),
			CleanupPolicy:     cfg[ConfigCleanupPolicy],
			MinInsyncReplicas: int(parseInt64(cfg[ConfigMinInsyncReplicas])),
			SampleTime:        now.UTC(),
		}
		details = append(details, detail)
	}
	sort.Slice(details, func(i, j int) bool { return details[i].Name < details[j].Name })
	return details, cfgErr
}

// BrokerDetails collects the inventory record of every broker. Disk-free is
// nil because Kafka's metadata and DescribeLogDirs APIs do not expose broker
// disk capacity; it is populated when another source provides it.
func BrokerDetails(ctx context.Context, client Client, now time.Time) ([]BrokerDetail, error) {
	cluster, err := client.DescribeCluster(ctx)
	if err != nil {
		return nil, fmt.Errorf("describe cluster: %w", err)
	}
	details := make([]BrokerDetail, 0, len(cluster.Brokers))
	for _, b := range cluster.Brokers {
		details = append(details, BrokerDetail{
			ID:                b.ID,
			Host:              b.Host,
			Port:              b.Port,
			Rack:              b.Rack,
			Controller:        b.ID == cluster.ControllerID,
			LeaderPartitions:  b.LeaderPartitions,
			ReplicaPartitions: b.ReplicaPartitions,
			SampleTime:        now.UTC(),
		})
	}
	sort.Slice(details, func(i, j int) bool { return details[i].ID < details[j].ID })
	return details, nil
}

func parseInt64(s string) int64 {
	v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// BrokerKey returns the host:port key used by the TUI broker tables.
func BrokerKey(host string, port int) string {
	return fmt.Sprintf("%s:%d", host, port)
}

// StaleTopics marks topics whose SampleTime is older than 3x interval.
func StaleTopics(details []TopicDetail, now time.Time, interval time.Duration) {
	for i := range details {
		details[i].Stale = IsStale(details[i].SampleTime, now, interval)
	}
}

// StaleBrokers marks brokers whose SampleTime is older than 3x interval.
func StaleBrokers(details []BrokerDetail, now time.Time, interval time.Duration) {
	for i := range details {
		details[i].Stale = IsStale(details[i].SampleTime, now, interval)
	}
}
