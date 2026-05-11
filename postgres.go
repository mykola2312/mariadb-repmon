package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

const postgresStandbyStatusQuery = `
WITH wal_receiver AS (
	SELECT
		status,
		receive_start_lsn::text AS receive_start_lsn,
		flushed_lsn::text AS received_lsn,
		latest_end_lsn::text AS latest_end_lsn,
		latest_end_time::text AS latest_end_time,
		slot_name,
		sender_host,
		sender_port::text AS sender_port
	FROM pg_stat_wal_receiver
)
SELECT
	pg_is_in_recovery()::text AS is_in_recovery,
	COALESCE(pg_last_wal_receive_lsn()::text, '') AS last_wal_receive_lsn,
	COALESCE(pg_last_wal_replay_lsn()::text, '') AS last_wal_replay_lsn,
	COALESCE(pg_last_xact_replay_timestamp()::text, '') AS last_xact_replay_timestamp,
	COALESCE((SELECT status FROM wal_receiver), '') AS wal_receiver_status,
	COALESCE((SELECT receive_start_lsn FROM wal_receiver), '') AS receive_start_lsn,
	COALESCE((SELECT received_lsn FROM wal_receiver), '') AS received_lsn,
	COALESCE((SELECT latest_end_lsn FROM wal_receiver), '') AS latest_end_lsn,
	COALESCE((SELECT latest_end_time FROM wal_receiver), '') AS latest_end_time,
	COALESCE((SELECT slot_name FROM wal_receiver), '') AS slot_name,
	COALESCE((SELECT sender_host FROM wal_receiver), '') AS sender_host,
	COALESCE((SELECT sender_port FROM wal_receiver), '') AS sender_port
`

type postgresIncident struct {
	Kind      incidentKind
	Signature string
	Summary   string
	Status    *postgresStatus
	Err       error
}

type postgresStatus struct {
	IsInRecovery            bool
	WALReceiverStatus       string
	LastWalReceiveLSN       string
	LastWalReplayLSN        string
	LastXactReplayTimestamp string
	ReceiveStartLSN         string
	ReceivedLSN             string
	LatestEndLSN            string
	LatestEndTime           string
	SlotName                string
	SenderHost              string
	SenderPort              int64
	PrimaryCurrentWalLSN    string
	ReplayLagBytes          *int64
}

type postgresMonitor struct {
	cfg                      config
	primaryDB                *sql.DB
	standbyDB                *sql.DB
	notifier                 *notifier
	prev                     postgresIncident
	havePrev                 bool
	unreachableSince         time.Time
	unreachableAlertSent     bool
	lastRecoverySignature    string
	lastFullRebuildSignature string
}

func (m *postgresMonitor) tick(ctx context.Context) {
	next := m.runOnce(ctx, m.prev, m.havePrev)
	m.prev = next
	m.havePrev = true
}

func (m *postgresMonitor) runOnce(ctx context.Context, prev postgresIncident, havePrev bool) postgresIncident {
	current := m.observe(ctx)

	switch current.Kind {
	case incidentUnreachable:
		m.lastRecoverySignature = ""
		m.lastFullRebuildSignature = ""
		if m.unreachableSince.IsZero() {
			m.unreachableSince = time.Now()
		}

		log.Printf("cannot read PostgreSQL standby status: %v", current.Err)
		if shouldNotifyUnreachable(m.unreachableSince, m.unreachableAlertSent, m.cfg.UnreachableAlertGracePeriod) {
			m.notify(ctx, fmt.Sprintf("PostgreSQL replication monitor cannot read standby status.\nError: %v", current.Err))
			m.unreachableAlertSent = true
		} else if !m.unreachableAlertSent && m.cfg.UnreachableAlertGracePeriod > 0 {
			remaining := m.cfg.UnreachableAlertGracePeriod - time.Since(m.unreachableSince)
			if remaining < 0 {
				remaining = 0
			}
			log.Printf("PostgreSQL unreachable alert suppressed during grace period, remaining=%s", remaining.Round(time.Second))
		}
		return current

	case incidentHealthy:
		wasUnreachableAlerted := m.unreachableAlertSent
		m.resetUnreachableTracking()
		m.lastRecoverySignature = ""
		m.lastFullRebuildSignature = ""
		if havePrev {
			switch prev.Kind {
			case incidentBroken:
				log.Printf("PostgreSQL replication recovered without local recovery action")
				m.notify(ctx, fmt.Sprintf("PostgreSQL replication recovered.\n%s", current.Summary))
			case incidentUnreachable:
				log.Printf("PostgreSQL standby reachable again and replication is healthy")
				if wasUnreachableAlerted {
					m.notify(ctx, fmt.Sprintf("PostgreSQL standby DB reachable again.\nReplication is healthy.\n%s", current.Summary))
				}
			}
		}
		return current

	case incidentBroken:
		wasUnreachableAlerted := m.unreachableAlertSent
		m.resetUnreachableTracking()
		if !havePrev {
			log.Printf("PostgreSQL replication broken:\n%s", current.Summary)
			m.notify(ctx, fmt.Sprintf("PostgreSQL replication broken.\n%s", current.Summary))
		} else {
			switch prev.Kind {
			case incidentHealthy:
				log.Printf("PostgreSQL replication broken:\n%s", current.Summary)
				m.notify(ctx, fmt.Sprintf("PostgreSQL replication broken.\n%s", current.Summary))
			case incidentBroken:
				if prev.Signature != current.Signature {
					log.Printf("PostgreSQL replication problem changed:\n%s", current.Summary)
					m.notify(ctx, fmt.Sprintf("PostgreSQL replication problem changed.\n%s", current.Summary))
				} else {
					log.Printf("PostgreSQL replication still broken, retrying recovery")
				}
			case incidentUnreachable:
				log.Printf("PostgreSQL standby reachable again, but replication is broken:\n%s", current.Summary)
				if wasUnreachableAlerted {
					m.notify(ctx, fmt.Sprintf("PostgreSQL standby DB reachable again, but replication is broken.\n%s", current.Summary))
				}
			}
		}

		if current.Status != nil && current.Status.isTransientConnecting() {
			log.Printf("PostgreSQL WAL receiver is still connecting; deferring recovery until the state settles")
			return current
		}

		if m.lastRecoverySignature == current.Signature {
			if m.cfg.PostgresAllowFullRebuild && current.Status != nil && current.Status.shouldAutoFullRebuild() && havePrev && prev.Kind == incidentBroken && prev.Signature == current.Signature {
				if m.lastFullRebuildSignature == current.Signature {
					log.Printf("automatic PostgreSQL standby rebuild already attempted for this incident; waiting for state change")
					return current
				}

				log.Printf("attempting automatic PostgreSQL standby rebuild: %s", current.Status.fullRebuildReason())
				rebuildState, recovered, err := m.tryFullRebuild(ctx, current.Signature)
				if err != nil {
					log.Printf("PostgreSQL full rebuild attempt failed: %v", err)
					return current
				}
				if recovered {
					log.Printf("PostgreSQL replication recovered after standby rebuild")
					m.notify(ctx, fmt.Sprintf("PostgreSQL replication recovered after standby rebuild.\n%s", rebuildState.Summary))
					return rebuildState
				}
				log.Printf("PostgreSQL replication still broken after standby rebuild attempt:\n%s", rebuildState.Summary)
				return rebuildState
			}

			log.Printf("PostgreSQL conservative recovery already attempted for this incident; waiting for state change")
			return current
		}

		m.lastRecoverySignature = current.Signature
		finalState, recovered, err := m.tryRecovery(ctx)
		if err != nil {
			log.Printf("PostgreSQL recovery attempt failed: %v", err)
			return current
		}
		if recovered {
			log.Printf("PostgreSQL replication recovered after recovery action")
			m.notify(ctx, fmt.Sprintf("PostgreSQL replication recovered.\n%s", finalState.Summary))
			return finalState
		}
		log.Printf("PostgreSQL replication still broken after recovery attempt:\n%s", finalState.Summary)
		return current

	default:
		log.Printf("unexpected PostgreSQL incident kind %q", current.Kind)
		return current
	}
}

func (m *postgresMonitor) observe(ctx context.Context) postgresIncident {
	status, err := m.readStandbyStatus(ctx)
	if err != nil {
		return postgresIncident{
			Kind:      incidentUnreachable,
			Signature: "unreachable",
			Err:       err,
		}
	}

	if status.isHealthy() {
		return postgresIncident{
			Kind:      incidentHealthy,
			Signature: "healthy",
			Summary:   status.summary(),
			Status:    status,
		}
	}

	return postgresIncident{
		Kind:      incidentBroken,
		Signature: status.signature(),
		Summary:   status.summary(),
		Status:    status,
	}
}

func (m *postgresMonitor) tryRecovery(ctx context.Context) (postgresIncident, bool, error) {
	recoveryCtx, cancel := context.WithTimeout(ctx, recoveryTimeout)
	defer cancel()

	log.Printf("attempting PostgreSQL conservative recovery: pg_reload_conf()")
	if err := m.reloadStandby(recoveryCtx); err != nil {
		return postgresIncident{}, false, fmt.Errorf("pg_reload_conf(): %w", err)
	}

	if strings.TrimSpace(m.cfg.PostgresRecoveryCommand) != "" {
		log.Printf("attempting PostgreSQL standby recovery command hook")
		if err := runShellCommand(recoveryCtx, m.cfg.PostgresRecoveryCommand); err != nil {
			return postgresIncident{}, false, fmt.Errorf("POSTGRES_RECOVERY_COMMAND failed: %w", err)
		}
	} else {
		log.Printf("POSTGRES_RECOVERY_COMMAND not configured; SQL reload is the only automatic PostgreSQL recovery action available")
	}

	updated, err := m.waitForRecoveryStatus(recoveryCtx, "PostgreSQL conservative recovery")
	if err != nil {
		return postgresIncident{}, false, err
	}
	if updated.isHealthy() {
		return postgresIncident{
			Kind:      incidentHealthy,
			Signature: "healthy",
			Summary:   updated.summary(),
			Status:    updated,
		}, true, nil
	}

	return postgresIncident{
		Kind:      incidentBroken,
		Signature: updated.signature(),
		Summary:   updated.summary(),
		Status:    updated,
	}, false, nil
}

func (m *postgresMonitor) tryFullRebuild(ctx context.Context, incidentSignature string) (postgresIncident, bool, error) {
	m.lastFullRebuildSignature = incidentSignature

	rebuildCtx, cancel := context.WithTimeout(ctx, m.cfg.PostgresFullRebuildTimeout)
	defer cancel()

	m.notify(ctx, "PostgreSQL replication monitor is starting an automatic standby rebuild.\nThis is destructive and should recreate the standby from a fresh pg_basebackup or an equivalent command.")
	log.Printf("starting automatic PostgreSQL standby rebuild via external command hook")

	if err := runShellCommand(rebuildCtx, m.cfg.PostgresFullRebuildCommand); err != nil {
		m.notify(ctx, fmt.Sprintf("PostgreSQL automatic standby rebuild failed.\nError: %v", err))
		return postgresIncident{}, false, err
	}

	verifyCtx, verifyCancel := context.WithTimeout(ctx, recoveryTimeout)
	defer verifyCancel()

	status, err := m.waitForRecoveryStatus(verifyCtx, "PostgreSQL full rebuild")
	if err != nil {
		m.notify(ctx, fmt.Sprintf("PostgreSQL automatic standby rebuild could not verify replication state.\nError: %v", err))
		return postgresIncident{}, false, err
	}
	if status.isHealthy() {
		return postgresIncident{
			Kind:      incidentHealthy,
			Signature: "healthy",
			Summary:   status.summary(),
			Status:    status,
		}, true, nil
	}

	m.notify(ctx, fmt.Sprintf("PostgreSQL automatic standby rebuild completed, but replication is still broken.\n%s", status.summary()))
	return postgresIncident{
		Kind:      incidentBroken,
		Signature: status.signature(),
		Summary:   status.summary(),
		Status:    status,
	}, false, nil
}

func (m *postgresMonitor) waitForRecoveryStatus(ctx context.Context, action string) (*postgresStatus, error) {
	var lastStatus *postgresStatus
	var lastErr error

	for {
		status, err := m.readStandbyStatus(ctx)
		if err == nil {
			lastStatus = status
			if status.isHealthy() {
				return status, nil
			}
			if !status.isTransientConnecting() {
				return status, nil
			}
		} else {
			lastErr = err
		}

		select {
		case <-ctx.Done():
			if lastStatus != nil {
				return lastStatus, nil
			}
			if lastErr != nil {
				return nil, fmt.Errorf("re-read PostgreSQL standby status after %s: %w", action, lastErr)
			}
			return nil, ctx.Err()
		case <-time.After(recoveryPollInterval):
		}
	}
}

func (m *postgresMonitor) readStandbyStatus(ctx context.Context) (*postgresStatus, error) {
	statusCtx, cancel := context.WithTimeout(ctx, slaveStatusTimeout)
	defer cancel()

	row, err := querySingleRow(statusCtx, m.standbyDB, postgresStandbyStatusQuery)
	if err != nil {
		return nil, err
	}

	status := parsePostgresStatus(row)
	if primaryLSN, err := m.readPrimaryCurrentWalLSN(statusCtx); err == nil {
		status.PrimaryCurrentWalLSN = primaryLSN
		status.ReplayLagBytes = computePostgresLagBytes(primaryLSN, status.LastWalReplayLSN)
	}

	return status, nil
}

func (m *postgresMonitor) readPrimaryCurrentWalLSN(ctx context.Context) (string, error) {
	row, err := querySingleRow(ctx, m.primaryDB, "SELECT CASE WHEN pg_is_in_recovery() THEN NULL ELSE pg_current_wal_lsn()::text END AS current_wal_lsn")
	if err != nil {
		return "", err
	}
	return getString(row, "current_wal_lsn"), nil
}

func (m *postgresMonitor) reloadStandby(ctx context.Context) error {
	var ok bool
	if err := m.standbyDB.QueryRowContext(ctx, "SELECT pg_reload_conf()").Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("pg_reload_conf() returned false")
	}
	return nil
}

func (m *postgresMonitor) notify(ctx context.Context, text string) {
	if !m.notifier.enabled {
		return
	}
	if err := m.notifier.send(ctx, text); err != nil {
		log.Printf("telegram notification failed: %v", err)
	}
}

func (m *postgresMonitor) resetUnreachableTracking() {
	m.unreachableSince = time.Time{}
	m.unreachableAlertSent = false
}

func parsePostgresStatus(row map[string]*string) *postgresStatus {
	return &postgresStatus{
		IsInRecovery:            parseBoolString(getString(row, "is_in_recovery")),
		WALReceiverStatus:       getString(row, "wal_receiver_status"),
		LastWalReceiveLSN:       getString(row, "last_wal_receive_lsn"),
		LastWalReplayLSN:        getString(row, "last_wal_replay_lsn"),
		LastXactReplayTimestamp: getString(row, "last_xact_replay_timestamp"),
		ReceiveStartLSN:         getString(row, "receive_start_lsn"),
		ReceivedLSN:             getString(row, "received_lsn"),
		LatestEndLSN:            getString(row, "latest_end_lsn"),
		LatestEndTime:           getString(row, "latest_end_time"),
		SlotName:                getString(row, "slot_name"),
		SenderHost:              getString(row, "sender_host"),
		SenderPort:              getIntOrZero(row, "sender_port"),
	}
}

func (s *postgresStatus) isHealthy() bool {
	return s.IsInRecovery && strings.EqualFold(strings.TrimSpace(s.WALReceiverStatus), "streaming")
}

func (s *postgresStatus) isTransientConnecting() bool {
	if !s.IsInRecovery {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(s.WALReceiverStatus)) {
	case "connecting", "starting", "stopping":
		return true
	default:
		return false
	}
}

func (s *postgresStatus) shouldAutoFullRebuild() bool {
	return s.IsInRecovery && !s.isHealthy()
}

func (s *postgresStatus) fullRebuildReason() string {
	if !s.IsInRecovery {
		return "standby is no longer in recovery mode"
	}
	if status := strings.TrimSpace(s.WALReceiverStatus); status != "" {
		return fmt.Sprintf("WAL receiver is not streaming (status=%s)", status)
	}
	return "standby is still in recovery mode but pg_stat_wal_receiver has no row"
}

func (s *postgresStatus) signature() string {
	if !s.IsInRecovery {
		return "postgres|not-in-recovery"
	}

	return strings.Join([]string{
		"postgres",
		strings.ToLower(strings.TrimSpace(s.WALReceiverStatus)),
		normalizeForSignature(s.LastWalReceiveLSN),
		normalizeForSignature(s.LastWalReplayLSN),
		normalizeForSignature(s.SlotName),
		normalizeForSignature(s.SenderHost),
	}, "|")
}

func (s *postgresStatus) summary() string {
	lines := []string{
		fmt.Sprintf("Is_In_Recovery: %t", s.IsInRecovery),
		fmt.Sprintf("WAL_Receiver_Status: %s", blankAsUnknown(s.WALReceiverStatus)),
		fmt.Sprintf("Primary_Current_WAL_LSN: %s", blankAsUnknown(s.PrimaryCurrentWalLSN)),
		fmt.Sprintf("Last_WAL_Receive_LSN: %s", blankAsUnknown(s.LastWalReceiveLSN)),
		fmt.Sprintf("Last_WAL_Replay_LSN: %s", blankAsUnknown(s.LastWalReplayLSN)),
		fmt.Sprintf("Replay_Lag_Bytes: %s", formatOptionalInt64(s.ReplayLagBytes)),
		fmt.Sprintf("Last_Xact_Replay_Timestamp: %s", blankAsUnknown(s.LastXactReplayTimestamp)),
		fmt.Sprintf("Receive_Start_LSN: %s", blankAsUnknown(s.ReceiveStartLSN)),
		fmt.Sprintf("Received_LSN: %s", blankAsUnknown(s.ReceivedLSN)),
		fmt.Sprintf("Latest_End_LSN: %s", blankAsUnknown(s.LatestEndLSN)),
		fmt.Sprintf("Latest_End_Time: %s", blankAsUnknown(s.LatestEndTime)),
		fmt.Sprintf("Slot_Name: %s", blankAsUnknown(s.SlotName)),
		fmt.Sprintf("Sender_Host: %s", blankAsUnknown(s.SenderHost)),
		fmt.Sprintf("Sender_Port: %d", s.SenderPort),
	}
	return strings.Join(lines, "\n")
}

func parseBoolString(value string) bool {
	parsed, err := strconv.ParseBool(strings.TrimSpace(value))
	if err != nil {
		return false
	}
	return parsed
}

func computePostgresLagBytes(primaryLSN, replayLSN string) *int64 {
	if strings.TrimSpace(primaryLSN) == "" || strings.TrimSpace(replayLSN) == "" {
		return nil
	}

	primary, err := parsePostgresLSN(primaryLSN)
	if err != nil {
		return nil
	}
	replay, err := parsePostgresLSN(replayLSN)
	if err != nil {
		return nil
	}
	if primary < replay {
		return nil
	}

	diff := int64(primary - replay)
	return &diff
}

func parsePostgresLSN(value string) (uint64, error) {
	parts := strings.Split(strings.TrimSpace(value), "/")
	if len(parts) != 2 {
		return 0, fmt.Errorf("invalid PostgreSQL LSN %q", value)
	}

	hi, err := strconv.ParseUint(parts[0], 16, 32)
	if err != nil {
		return 0, err
	}
	lo, err := strconv.ParseUint(parts[1], 16, 32)
	if err != nil {
		return 0, err
	}

	return (hi << 32) | lo, nil
}

func formatOptionalInt64(value *int64) string {
	if value == nil {
		return "unknown"
	}
	return strconv.FormatInt(*value, 10)
}

func shouldNotifyUnreachable(since time.Time, alertSent bool, grace time.Duration) bool {
	if alertSent {
		return false
	}
	if grace <= 0 {
		return true
	}
	if since.IsZero() {
		return false
	}
	return time.Since(since) >= grace
}

func runShellCommand(ctx context.Context, command string) error {
	var output strings.Builder

	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", command)
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%w: %s", err, summarizeOutput(output.String()))
	}
	return nil
}
