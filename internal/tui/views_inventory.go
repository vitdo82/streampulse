// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package tui

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"

	"github.com/pulsedev/streampulse/internal/inventory"
	"github.com/pulsedev/streampulse/internal/scraper"
)

const avgMessageSize = 100

// topicDetailsFromStore builds the shared topic inventory records from the
// latest persisted metric samples, tags, and sample timestamps.
func topicDetailsFromStore(
	latest map[string]map[string]float64,
	sampleTS map[string]map[string]time.Time,
	tags map[string]map[string]map[string]string,
) map[string]inventory.TopicDetail {
	out := make(map[string]inventory.TopicDetail, len(latest[scraper.MetricTopicPartitionCount]))
	for name, partitions := range latest[scraper.MetricTopicPartitionCount] {
		cfg := tags[scraper.MetricTopicConfigs][name]
		messages := int64(latest[scraper.MetricTopicMessages][name])
		size := int64(latest[scraper.MetricTopicSizeBytes][name])
		if _, ok := latest[scraper.MetricTopicSizeBytes][name]; !ok {
			size = messages * avgMessageSize
		}
		out[name] = inventory.TopicDetail{
			Name:              name,
			Partitions:        int(partitions),
			ReplicationFactor: int(latest[scraper.MetricTopicReplicationFactor][name]),
			ISRShrinkCount:    int(latest[scraper.MetricTopicISRShrinkCount][name]),
			SizeBytes:         size,
			MessageCount:      messages,
			RetentionMS:       parseInt64(cfg[inventory.ConfigRetentionMS]),
			RetentionBytes:    parseInt64(cfg[inventory.ConfigRetentionBytes]),
			CleanupPolicy:     cfg[inventory.ConfigCleanupPolicy],
			MinInsyncReplicas: int(parseInt64(cfg[inventory.ConfigMinInsyncReplicas])),
			SampleTime:        sampleTS[scraper.MetricTopicPartitionCount][name],
		}
	}
	return out
}

// brokerDetailsFromStore builds the shared broker inventory records from the
// latest persisted metric samples, tags, and sample timestamps.
func brokerDetailsFromStore(
	latest map[string]map[string]float64,
	sampleTS map[string]map[string]time.Time,
	tags map[string]map[string]map[string]string,
) map[string]inventory.BrokerDetail {
	out := make(map[string]inventory.BrokerDetail, len(latest[scraper.MetricBrokerLeaderPartitions]))
	for key, leaders := range latest[scraper.MetricBrokerLeaderPartitions] {
		info := tags[scraper.MetricBrokerInfo][key]
		host, port := splitBrokerKey(key)
		if info["host"] != "" {
			host = info["host"]
		}
		id, _ := strconv.Atoi(info["id"])
		detail := inventory.BrokerDetail{
			ID:                id,
			Host:              host,
			Port:              port,
			Rack:              info["rack"],
			Controller:        latest[scraper.MetricBrokerController][key] == 1,
			LeaderPartitions:  int(leaders),
			ReplicaPartitions: int(latest[scraper.MetricBrokerReplicaPartitions][key]),
			SampleTime:        sampleTS[scraper.MetricBrokerLeaderPartitions][key],
		}
		if free, ok := latest[scraper.MetricBrokerDiskFreeBytes][key]; ok {
			v := int64(free)
			detail.DiskFreeBytes = &v
		}
		out[key] = detail
	}
	return out
}

func splitBrokerKey(key string) (string, int) {
	host, portStr, err := net.SplitHostPort(key)
	if err != nil {
		return key, 0
	}
	port, _ := strconv.Atoi(portStr)
	return host, port
}

func parseInt64(s string) int64 {
	v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// openSelectedDetail opens the detail overlay for the selected topic or broker.
func (m *Model) openSelectedDetail() {
	switch m.activeTab {
	case 1:
		if len(m.topicsTable.Rows()) == 0 {
			return
		}
		row := m.topicsTable.SelectedRow()
		if len(row) == 0 || row[0] == "No data" || strings.HasPrefix(row[0], "No match") {
			return
		}
		m.openDetailView("topic", row[0])
	case 0:
		if len(m.brokersTable.Rows()) == 0 {
			return
		}
		row := m.brokersTable.SelectedRow()
		if len(row) == 0 || row[0] == "No data" {
			return
		}
		m.openDetailView("broker", row[0])
	}
}

func (m *Model) openDetailView(kind, key string) {
	m.detailKind = kind
	m.detailKey = key
	width, height := m.width, m.height-8
	if width < 40 {
		width = 80
	}
	if height < 5 {
		height = 5
	}
	vp := viewport.New(width, height)
	m.detailView = &vp
	m.refreshDetailView()
}

func (m *Model) closeDetailView() {
	m.detailKind = ""
	m.detailKey = ""
	m.detailView = nil
}

func (m *Model) refreshDetailView() {
	if m.detailKind == "" || m.detailView == nil {
		return
	}
	m.detailView.SetContent(m.detailContent())
}

// detailContent renders the inventory fields of the open detail view.
func (m *Model) detailContent() string {
	var lines []string
	switch m.detailKind {
	case "topic":
		d, ok := m.topicDetails[m.detailKey]
		if !ok {
			return "no detail available"
		}
		stale := d.Stale || m.isStale(d.SampleTime)
		lines = []string{
			fmt.Sprintf("Name: %s", d.Name),
			fmt.Sprintf("Partitions: %d", d.Partitions),
			fmt.Sprintf("Replication factor: %d", d.ReplicationFactor),
			fmt.Sprintf("ISR shrink count: %d", d.ISRShrinkCount),
			fmt.Sprintf("Size: %s (%d bytes)", humanBytes(d.SizeBytes), d.SizeBytes),
			fmt.Sprintf("Message count: %d", d.MessageCount),
			fmt.Sprintf("retention.ms: %d", d.RetentionMS),
			fmt.Sprintf("retention.bytes: %d", d.RetentionBytes),
			fmt.Sprintf("cleanup.policy: %s", valueOrDash(d.CleanupPolicy)),
			fmt.Sprintf("min.insync.replicas: %d", d.MinInsyncReplicas),
			sampleLine(d.SampleTime, stale),
		}
	case "broker":
		d, ok := m.brokerDetails[m.detailKey]
		if !ok {
			return "no detail available"
		}
		stale := d.Stale || m.isStale(d.SampleTime)
		diskFree := "-"
		if d.DiskFreeBytes != nil {
			diskFree = fmt.Sprintf("%s (%d bytes)", humanBytes(*d.DiskFreeBytes), *d.DiskFreeBytes)
		}
		controller := "no"
		if d.Controller {
			controller = "yes"
		}
		lines = []string{
			fmt.Sprintf("ID: %d", d.ID),
			fmt.Sprintf("Host: %s", d.Host),
			fmt.Sprintf("Port: %d", d.Port),
			fmt.Sprintf("Rack: %s", valueOrDash(d.Rack)),
			fmt.Sprintf("Controller: %s", controller),
			fmt.Sprintf("Leader partitions: %d", d.LeaderPartitions),
			fmt.Sprintf("Replica partitions: %d", d.ReplicaPartitions),
			fmt.Sprintf("Disk free: %s", diskFree),
			sampleLine(d.SampleTime, stale),
		}
	}
	return strings.Join(lines, "\n")
}

func (m *Model) isStale(sampleTime time.Time) bool {
	interval := m.sampleInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	now := time.Now
	if m.now != nil {
		now = m.now
	}
	return inventory.IsStale(sampleTime, now(), interval)
}

func sampleLine(t time.Time, stale bool) string {
	value := "-"
	if !t.IsZero() {
		value = t.UTC().Format("2006-01-02 15:04:05 UTC")
	}
	if stale {
		return fmt.Sprintf("Sample: %s  [STALE: older than 3× interval]", value)
	}
	return fmt.Sprintf("Sample: %s", value)
}

func valueOrDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for v := n / unit; v >= unit; v /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// handleDetailViewKey handles keys while a topic/broker detail is open.
func (m *Model) handleDetailViewKey(msg tea.KeyMsg) tea.Cmd {
	switch msg.String() {
	case "esc":
		m.closeDetailView()
	case "q", "ctrl+c":
		return tea.Quit
	case "j", "down":
		if m.detailView != nil {
			m.detailView.LineDown(1)
		}
	case "k", "up":
		if m.detailView != nil {
			m.detailView.LineUp(1)
		}
	case "pgdown":
		if m.detailView != nil {
			m.detailView.LineDown(m.detailView.Height)
		}
	case "pgup":
		if m.detailView != nil {
			m.detailView.LineUp(m.detailView.Height)
		}
	}
	return nil
}

// renderDetailView renders the topic or broker detail overlay.
func (m *Model) renderDetailView() string {
	title := "DETAIL"
	switch m.detailKind {
	case "topic":
		title = fmt.Sprintf("▤ TOPIC DETAIL — %s", m.detailKey)
	case "broker":
		title = fmt.Sprintf("▦ BROKER DETAIL — %s", m.detailKey)
	}
	heading := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("#A78BFA")).
		Padding(1, 0).Render(title)

	body := m.detailContent()
	if m.detailView != nil {
		m.detailView.SetContent(body)
		body = m.detailView.View()
	}
	return lipgloss.JoinVertical(lipgloss.Left,
		heading,
		body,
		helpStyle.Render("  esc: close  │  j/k: scroll"),
	)
}
