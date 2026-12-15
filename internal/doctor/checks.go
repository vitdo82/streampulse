// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 StreamPulse contributors

package doctor

import (
	"context"
	"crypto/tls"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/pulsedev/streampulse/internal/config"
	"github.com/pulsedev/streampulse/internal/kafka"
	askg "github.com/segmentio/kafka-go"
	_ "modernc.org/sqlite"
)

const (
	docsConfig    = "docs/design/configuration.md#failure-modes"
	docsSecrets   = "docs/design/configuration.md#secrets-handling"
	docsSecurity  = "docs/design/security.md#failure-modes"
	docsStorage   = "docs/design/storage.md#failure-modes"
	docsRetention = "docs/design/storage.md#purge-complete-retention"
	docsDaemon    = "docs/design/daemon.md#failure-modes"
	docsProm      = "docs/design/daemon.md#prometheus-endpoint"
	docsAlerts    = "docs/design/alerts.md#notifiers"

	maxClockSkew = 5 * time.Minute
)

func (r *runner) checkConfig() Result {
	const name = "config"
	if r.in.ConfigParseErr != nil {
		return fail(name, "config parse failed: "+r.in.ConfigParseErr.Error(),
			"Fix YAML syntax or the --config path, then rerun doctor.", docsConfig)
	}
	if r.in.ConfigValidationErr != nil {
		return fail(name, "config validation failed: "+r.in.ConfigValidationErr.Error(),
			"Fix the listed config fields, then rerun doctor.", docsConfig)
	}
	if len(r.in.UnknownKeys) > 0 {
		return fail(name, "unknown config keys: "+strings.Join(r.in.UnknownKeys, ", "),
			"Remove or correct unknown keys so typos do not silently fall back to defaults.", docsConfig)
	}
	if r.in.Path == "" {
		return pass(name, "config loaded from defaults (no config file)")
	}
	return pass(name, "config parsed, no unknown keys ("+r.in.Path+")")
}

func (r *runner) checkSecrets() Result {
	const name = "secrets"
	var missing []string
	required := 0
	check := func(envName string) {
		if envName == "" {
			return
		}
		required++
		if r.opts.Getenv(envName) == "" {
			missing = append(missing, envName)
		}
	}
	mech := r.cfg.Kafka.SASL.Mechanism
	if mech != "" && mech != "aws-iam" {
		if r.cfg.Kafka.SASL.PasswordEnv == "" {
			missing = append(missing, "kafka.sasl.password_env (not configured)")
			required++
		} else {
			check(r.cfg.Kafka.SASL.PasswordEnv)
		}
	}
	for _, rule := range r.cfg.Alerts {
		for _, ch := range rule.Notify {
			if ch.WebhookEnv != "" {
				check(ch.WebhookEnv)
			} else if looksEnvName(ch.Webhook) {
				check(ch.Webhook)
			}
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return fail(name, "missing secret env: "+strings.Join(missing, ", "),
			"Export the named environment variables with their secret values; never put secrets in YAML.", docsSecrets)
	}
	if required == 0 {
		return pass(name, "no secret env references configured")
	}
	return pass(name, fmt.Sprintf("%d secret env reference(s) present", required))
}

func (r *runner) checkBrokerTCP(ctx context.Context) Result {
	const name = "broker_tcp"
	brokers, _ := kafka.NormalizeBrokers(r.cfg.Brokers)
	if len(brokers) == 0 {
		return fail(name, "no brokers configured",
			"Set brokers in config or with --brokers.", docsConfig)
	}
	var unreachable []string
	for _, b := range brokers {
		cctx, cancel := context.WithTimeout(ctx, r.opts.Timeout)
		conn, err := r.opts.DialContext(cctx, "tcp", b)
		cancel()
		if err != nil {
			unreachable = append(unreachable, b)
			continue
		}
		conn.Close()
	}
	if len(unreachable) == 0 {
		return pass(name, fmt.Sprintf("%d broker(s) reachable over TCP", len(brokers)))
	}
	if len(unreachable) == len(brokers) {
		return fail(name, "TCP unreachable: "+strings.Join(unreachable, ", "),
			"Check broker addresses, DNS, firewall, and security group rules.", docsConfig)
	}
	return warn(name, fmt.Sprintf("%d/%d brokers reachable; unreachable: %s",
		len(brokers)-len(unreachable), len(brokers), strings.Join(unreachable, ", ")),
		"Check the unreachable broker addresses, DNS, and network/firewall rules.", docsConfig)
}

func dialerForConfig(cfg *config.Config) (*askg.Dialer, []string, error) {
	brokers, secure := kafka.NormalizeBrokers(cfg.Brokers)
	opts := kafka.Options{
		TLS: kafka.TLSOptions{
			Enabled:            cfg.Kafka.TLS.Enabled || secure,
			CAFile:             cfg.Kafka.TLS.CAFile,
			CertFile:           cfg.Kafka.TLS.CertFile,
			KeyFile:            cfg.Kafka.TLS.KeyFile,
			InsecureSkipVerify: cfg.Kafka.TLS.InsecureSkipVerify,
		},
		SASL: kafka.SASLOptions{
			Mechanism:   cfg.Kafka.SASL.Mechanism,
			Username:    cfg.Kafka.SASL.Username,
			PasswordEnv: cfg.Kafka.SASL.PasswordEnv,
		},
	}
	d, err := kafka.NewDialer(opts)
	return d, brokers, err
}

func (r *runner) checkHandshake(ctx context.Context) Result {
	const name = "kafka_handshake"
	d, brokers, err := dialerForConfig(r.cfg)
	if err != nil {
		return fail(name, "cannot build Kafka connection: "+err.Error(),
			"Fix Kafka TLS/SASL configuration, then rerun doctor.", docsSecurity)
	}
	if len(brokers) == 0 {
		return fail(name, "no brokers configured",
			"Set brokers in config or with --brokers.", docsConfig)
	}
	var lastErr error
	for _, b := range brokers {
		cctx, cancel := context.WithTimeout(ctx, r.opts.Timeout)
		conn, err := d.DialContext(cctx, "tcp", b)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		_ = conn.SetDeadline(time.Now().Add(r.opts.Timeout))
		versions, err := conn.ApiVersions()
		conn.Close()
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		return pass(name, fmt.Sprintf("ApiVersions handshake succeeded (%d APIs)", len(versions)))
	}
	return fail(name, "Kafka handshake failed: "+lastErr.Error(),
		"Verify the broker speaks Kafka, matches TLS/SASL settings, and is not behind a non-Kafka proxy.", docsSecurity)
}

func (r *runner) checkTLS(ctx context.Context) Result {
	const name = "tls"
	brokers, secure := kafka.NormalizeBrokers(r.cfg.Brokers)
	if !r.cfg.Kafka.TLS.Enabled && !secure {
		return pass(name, "TLS disabled")
	}
	tlsCfg, err := kafka.BuildTLSConfig(kafka.TLSOptions{
		Enabled:            true,
		CAFile:             r.cfg.Kafka.TLS.CAFile,
		CertFile:           r.cfg.Kafka.TLS.CertFile,
		KeyFile:            r.cfg.Kafka.TLS.KeyFile,
		InsecureSkipVerify: r.cfg.Kafka.TLS.InsecureSkipVerify,
	})
	if err != nil {
		return fail(name, "TLS config failed: "+err.Error(),
			"Check kafka.tls.ca_file, cert_file, and key_file paths and permissions.", docsSecurity)
	}
	if len(brokers) == 0 {
		return fail(name, "no brokers configured",
			"Set brokers in config or with --brokers.", docsConfig)
	}
	var failed []string
	ok := 0
	for _, b := range brokers {
		host, _, err := net.SplitHostPort(b)
		if err != nil {
			failed = append(failed, b)
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, r.opts.Timeout)
		raw, err := r.opts.DialContext(cctx, "tcp", b)
		if err != nil {
			cancel()
			failed = append(failed, b)
			continue
		}
		cfg := tlsCfg.Clone()
		if cfg.ServerName == "" {
			cfg.ServerName = host
		}
		tc := tls.Client(raw, cfg)
		err = tc.HandshakeContext(cctx)
		tc.Close()
		cancel()
		if err != nil {
			failed = append(failed, b)
			continue
		}
		ok++
	}
	if ok == 0 {
		return fail(name, fmt.Sprintf("TLS handshake failed for %d broker(s)", len(failed)),
			"Verify broker CA/cert/key files, certificate chain, and hostname match the broker address.", docsSecurity)
	}
	if len(failed) > 0 {
		return warn(name, fmt.Sprintf("%d/%d brokers passed TLS handshake; failed: %s",
			ok, len(brokers), strings.Join(failed, ", ")),
			"Check the failing brokers' certificate chain and hostname.", docsSecurity)
	}
	if tlsCfg.InsecureSkipVerify {
		return warn(name, fmt.Sprintf("TLS handshake succeeded for %d broker(s), but insecure_skip_verify disables verification", ok),
			"Remove kafka.tls.insecure_skip_verify and configure the broker CA certificate.", docsSecurity)
	}
	return pass(name, fmt.Sprintf("TLS chain and hostname verified for %d broker(s)", ok))
}

func (r *runner) checkSASL(ctx context.Context) Result {
	const name = "sasl_auth"
	mech := r.cfg.Kafka.SASL.Mechanism
	if mech == "" {
		return pass(name, "SASL disabled")
	}
	if mech != "aws-iam" && r.cfg.Kafka.SASL.Username == "" {
		return fail(name, fmt.Sprintf("SASL %s requires kafka.sasl.username", mech),
			"Set kafka.sasl.username and kafka.sasl.password_env.", docsSecurity)
	}
	d, brokers, err := dialerForConfig(r.cfg)
	if err != nil {
		return fail(name, "SASL config failed: "+err.Error(),
			"Check kafka.sasl settings and the password environment variable.", docsSecurity)
	}
	if len(brokers) == 0 {
		return fail(name, "no brokers configured",
			"Set brokers in config or with --brokers.", docsConfig)
	}
	var lastErr error
	for _, b := range brokers {
		cctx, cancel := context.WithTimeout(ctx, r.opts.Timeout)
		conn, err := d.DialContext(cctx, "tcp", b)
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		conn.Close()
		return pass(name, fmt.Sprintf("SASL %s auth succeeded", mech))
	}
	return fail(name, fmt.Sprintf("SASL %s auth failed: %v", mech, lastErr),
		"Verify username, password environment value, mechanism, and broker SASL listener settings.", docsSecurity)
}

func (r *runner) checkStorage(ctx context.Context) Result {
	const name = "storage"
	if r.cfg.Storage.Type != "" && r.cfg.Storage.Type != "sqlite" {
		return fail(name, fmt.Sprintf("storage type %q is not implemented", r.cfg.Storage.Type),
			"Set storage.type to sqlite for this release.", docsStorage)
	}
	rawPath := r.cfg.Storage.SQLite.Path
	if rawPath == "" {
		rawPath = "~/.streampulse/state.db"
	}
	path, err := expandHome(rawPath)
	if err != nil {
		return fail(name, "cannot resolve database path: "+err.Error(),
			"Set storage.sqlite.path to a writable absolute path.", docsStorage)
	}
	if path == ":memory:" {
		return pass(name, "in-memory SQLite database")
	}

	info, statErr := os.Stat(path)
	exists := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		return fail(name, "cannot stat database path: "+statErr.Error(),
			"Fix storage.sqlite.path permissions or point it to a writable directory.", docsStorage)
	}
	if exists {
		if info.IsDir() {
			return fail(name, "database path is a directory: "+path,
				"Point storage.sqlite.path at a file, not a directory.", docsStorage)
		}
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			return fail(name, "database path not writable: "+err.Error(),
				"Fix file ownership/permissions on storage.sqlite.path.", docsStorage)
		}
		f.Close()
	} else {
		dir, err := nearestExistingDir(filepath.Dir(path))
		if err != nil {
			return fail(name, "database directory unavailable: "+err.Error(),
				"Create a writable parent directory for storage.sqlite.path.", docsStorage)
		}
		f, err := os.CreateTemp(dir, ".streampulse-doctor-*")
		if err != nil {
			return fail(name, "database directory not writable: "+err.Error(),
				"Fix directory permissions for storage.sqlite.path.", docsStorage)
		}
		tmp := f.Name()
		f.Close()
		_ = os.Remove(tmp)
	}

	if exists && info.Size() > 0 {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			return fail(name, "cannot open SQLite database: "+err.Error(),
				"Back up and repair or replace the corrupted SQLite file.", docsStorage)
		}
		db.SetMaxOpenConns(1)
		cctx, cancel := context.WithTimeout(ctx, r.opts.Timeout)
		var result string
		queryErr := db.QueryRowContext(cctx, "PRAGMA integrity_check").Scan(&result)
		cancel()
		_ = db.Close()
		if queryErr != nil {
			return fail(name, "SQLite integrity check failed: "+queryErr.Error(),
				"Back up and repair or replace the corrupted SQLite file.", docsStorage)
		}
		if result != "ok" {
			return fail(name, "SQLite integrity check failed: "+result,
				"Back up and repair or replace the corrupted SQLite file.", docsStorage)
		}
		return pass(name, "database path writable, integrity ok ("+path+")")
	}
	if exists {
		return pass(name, "database path writable ("+path+")")
	}
	return pass(name, "new database path writable ("+path+")")
}

func (r *runner) checkDisk() Result {
	const name = "disk_free"
	rawPath := r.cfg.Storage.SQLite.Path
	if rawPath == "" {
		rawPath = "~/.streampulse/state.db"
	}
	path, err := expandHome(rawPath)
	if err != nil {
		return fail(name, "cannot resolve database path: "+err.Error(),
			"Set storage.sqlite.path to a writable absolute path.", docsRetention)
	}
	if path == ":memory:" {
		return pass(name, "in-memory SQLite database needs no disk headroom")
	}
	dir, err := nearestExistingDir(filepath.Dir(path))
	if err != nil {
		return fail(name, "cannot find existing directory for disk check: "+err.Error(),
			"Create a writable parent directory for storage.sqlite.path.", docsRetention)
	}
	free, _, err := r.opts.Statfs(dir)
	if err != nil {
		return fail(name, "cannot stat free disk: "+err.Error(),
			"Check filesystem health and permissions for storage.sqlite.path.", docsRetention)
	}
	interval := 5 * time.Second
	if d, err := r.cfg.ParseScrapeInterval(); err == nil {
		interval = d
	}
	need := retentionPlanBytes(interval)
	if free < need {
		return fail(name, fmt.Sprintf("free %s < retention plan estimate %s", humanBytes(free), humanBytes(need)),
			"Free disk space or shorten the retention plan before starting the daemon.", docsRetention)
	}
	if free < 2*need {
		return warn(name, fmt.Sprintf("free %s is tight for retention plan estimate %s", humanBytes(free), humanBytes(need)),
			"Add disk headroom or shorten the retention plan before long-term collection.", docsRetention)
	}
	return pass(name, fmt.Sprintf("free %s covers retention plan estimate %s (raw 24h, hourly 90d, daily 365d)",
		humanBytes(free), humanBytes(need)))
}

// retentionPlanBytes estimates the SQLite footprint of the documented
// retention plan. The metric count is a planning assumption, not a guarantee.
func retentionPlanBytes(interval time.Duration) uint64 {
	const metricsPerScrape = 100
	const rowBytes = 192
	if interval <= 0 {
		interval = 5 * time.Second
	}
	rawRows := uint64((24*time.Hour)/interval) * metricsPerScrape
	hourlyRows := uint64(90*24) * metricsPerScrape
	dailyRows := uint64(365) * metricsPerScrape
	return (rawRows + hourlyRows + dailyRows) * rowBytes
}

func (r *runner) checkClock(ctx context.Context) Result {
	const name = "clock_skew"
	brokers, _ := kafka.NormalizeBrokers(r.cfg.Brokers)
	if len(brokers) == 0 {
		return warn(name, "no brokers configured to sample broker clock",
			"Configure at least one broker to compare clocks.", docsDaemon)
	}
	var brokerTime time.Time
	var err error
	if r.opts.BrokerTime != nil {
		brokerTime, err = r.opts.BrokerTime(ctx, r.cfg, brokers)
	} else {
		brokerTime, err = sampleBrokerTime(ctx, r.cfg, brokers, r.opts.Timeout)
	}
	if err != nil {
		return warn(name, "could not sample broker clock: "+err.Error(),
			"Ensure at least one topic has a message timestamp, then rerun doctor.", docsDaemon)
	}
	skew := r.opts.Now().Sub(brokerTime)
	if skew < 0 {
		skew = -skew
	}
	if skew > maxClockSkew {
		return fail(name, fmt.Sprintf("clock skew %s exceeds threshold %s", skew.Round(time.Second), maxClockSkew),
			"Enable NTP/chrony on this host and the Kafka brokers.", docsDaemon)
	}
	return pass(name, fmt.Sprintf("clock skew %s (threshold %s)", skew.Round(time.Second), maxClockSkew))
}

func sampleBrokerTime(ctx context.Context, cfg *config.Config, brokers []string, timeout time.Duration) (time.Time, error) {
	if len(brokers) == 0 {
		return time.Time{}, fmt.Errorf("no brokers configured")
	}
	d, _, err := dialerForConfig(cfg)
	if err != nil {
		return time.Time{}, err
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := d.DialContext(cctx, "tcp", brokers[0])
	if err != nil {
		return time.Time{}, err
	}
	partitions, err := conn.ReadPartitions()
	conn.Close()
	if err != nil {
		return time.Time{}, err
	}
	sort.Slice(partitions, func(i, j int) bool {
		if partitions[i].Topic == partitions[j].Topic {
			return partitions[i].ID < partitions[j].ID
		}
		return partitions[i].Topic < partitions[j].Topic
	})
	for _, p := range partitions {
		if strings.HasPrefix(p.Topic, "__") || p.Error != nil {
			continue
		}
		addr := brokers[0]
		if p.Leader.Host != "" && p.Leader.Port != 0 {
			addr = net.JoinHostPort(p.Leader.Host, strconv.Itoa(p.Leader.Port))
		}
		lc, err := d.DialLeader(cctx, "tcp", addr, p.Topic, p.ID)
		if err != nil {
			continue
		}
		last, err := lc.ReadLastOffset()
		if err != nil || last <= 0 {
			lc.Close()
			continue
		}
		_ = lc.SetDeadline(time.Now().Add(timeout))
		if _, err := lc.Seek(last-1, askg.SeekAbsolute); err != nil {
			lc.Close()
			continue
		}
		msg, err := lc.ReadMessage(1 << 20)
		lc.Close()
		if err != nil || msg.Time.IsZero() {
			continue
		}
		return msg.Time, nil
	}
	return time.Time{}, fmt.Errorf("no recent message timestamp available")
}

func (r *runner) checkAlertChannels() Result {
	const name = "alert_channels"
	var problems []string
	count := 0
	for _, rule := range r.cfg.Alerts {
		for _, ch := range rule.Notify {
			count++
			typ := strings.ToLower(strings.TrimSpace(ch.Type))
			switch typ {
			case "slack", "pagerduty":
				target := ch.Webhook
				if target == "" {
					target = ch.WebhookEnv
				}
				if target == "" {
					problems = append(problems, fmt.Sprintf("%s: missing webhook/webhook_env", rule.Name))
					continue
				}
				if ch.WebhookEnv != "" && r.opts.Getenv(ch.WebhookEnv) == "" {
					problems = append(problems, fmt.Sprintf("%s: env %s not set", rule.Name, ch.WebhookEnv))
					continue
				}
				if ch.WebhookEnv == "" && looksEnvName(target) && r.opts.Getenv(target) == "" {
					problems = append(problems, fmt.Sprintf("%s: env %s not set", rule.Name, target))
					continue
				}
				if strings.Contains(target, "://") {
					u, err := url.Parse(target)
					if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
						problems = append(problems, fmt.Sprintf("%s: invalid %s webhook URL", rule.Name, typ))
					}
				}
			case "email":
				if len(splitRecipients(ch.To)) == 0 {
					problems = append(problems, fmt.Sprintf("%s: email channel has no recipients", rule.Name))
				}
			default:
				problems = append(problems, fmt.Sprintf("%s: unknown channel type %q", rule.Name, ch.Type))
			}
		}
	}
	if len(problems) > 0 {
		return fail(name, strings.Join(problems, "; "),
			"Fix alert notify channel types, webhook env vars, or recipients.", docsAlerts)
	}
	if count == 0 {
		return pass(name, "no alert channels configured")
	}
	return pass(name, fmt.Sprintf("%d alert channel(s) validated (dry run; nothing sent)", count))
}

func (r *runner) checkPrometheusBind() Result {
	const name = "prometheus_bind"
	addr := r.cfg.Prometheus.Listen
	if addr == "" {
		addr = ":9090"
	}
	ln, err := r.opts.Listen("tcp", addr)
	if err != nil {
		return fail(name, fmt.Sprintf("cannot bind %s: %v", addr, err),
			"Change prometheus.listen or stop the process already using that port.", docsProm)
	}
	_ = ln.Close()
	return pass(name, "bound "+addr+" successfully (listener released)")
}

func looksEnvName(s string) bool {
	if len(s) < 3 || strings.ContainsAny(s, ":/") || !strings.Contains(s, "_") {
		return false
	}
	for _, r := range s {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' {
			return false
		}
	}
	return true
}

func splitRecipients(s string) []string {
	var out []string
	for _, r := range strings.Split(s, ",") {
		if r = strings.TrimSpace(r); r != "" {
			out = append(out, r)
		}
	}
	return out
}

func expandHome(path string) (string, error) {
	if path == "~" {
		return os.UserHomeDir()
	}
	if strings.HasPrefix(path, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		return filepath.Join(home, path[2:]), nil
	}
	return path, nil
}

func nearestExistingDir(dir string) (string, error) {
	for {
		info, err := os.Stat(dir)
		if err == nil {
			if !info.IsDir() {
				return "", fmt.Errorf("%s is not a directory", dir)
			}
			return dir, nil
		}
		if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("no existing parent directory for %s", dir)
		}
		dir = parent
	}
}

func statfsFree(path string) (free, total uint64, err error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), uint64(st.Blocks) * uint64(st.Bsize), nil
}

func humanBytes(n uint64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := uint64(unit), 0
	for n/div >= unit && exp < 4 {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTP"[exp])
}
