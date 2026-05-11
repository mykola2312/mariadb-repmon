package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const (
	defaultPollInterval   = 10 * time.Second
	slaveStatusTimeout    = 20 * time.Second
	recoveryTimeout       = 60 * time.Second
	recoverySettleTimeout = 15 * time.Second
	recoveryPollInterval  = 2 * time.Second
	defaultRebuildTimeout = 2 * time.Hour
	telegramTimeout       = 10 * time.Second
	httpResponseBodyLimit = 4096
)

var (
	errNoRows        = errors.New("query returned no rows")
	errNoSlaveStatus = errors.New("SHOW SLAVE STATUS returned no rows")
	safeBinlogFile   = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)
	masterDataRegexp = regexp.MustCompile(`MASTER_LOG_FILE='([^']+)',\s*MASTER_LOG_POS=(\d+)`)
	systemDatabases  = map[string]struct{}{
		"information_schema": {},
		"mysql":              {},
		"performance_schema": {},
		"sys":                {},
	}
)

type config struct {
	MariaDBEnabled              bool
	MasterDSN                   string
	SlaveDSN                    string
	PollInterval                time.Duration
	UnreachableAlertGracePeriod time.Duration
	AllowReposition             bool
	AllowFullRebuild            bool
	FullRebuildTimeout          time.Duration
	FullRebuildDumpCommand      string
	FullRebuildImportCommand    string
	FullRebuildIncludeSystemDBs bool
	PostgresEnabled             bool
	PostgresPrimaryDSN          string
	PostgresStandbyDSN          string
	PostgresRecoveryCommand     string
	PostgresAllowFullRebuild    bool
	PostgresFullRebuildTimeout  time.Duration
	PostgresFullRebuildCommand  string
	TelegramToken               string
	TelegramChatID              string
}

type incidentKind string

const (
	incidentHealthy     incidentKind = "healthy"
	incidentBroken      incidentKind = "broken"
	incidentUnreachable incidentKind = "unreachable"
)

type incident struct {
	Kind      incidentKind
	Signature string
	Summary   string
	Status    *slaveStatus
	Err       error
}

type slaveStatus struct {
	SlaveIORunning      string
	SlaveSQLRunning     string
	SlaveIOState        string
	SecondsBehindMaster *int64
	LastIOErrno         int64
	LastIOError         string
	LastSQLErrno        int64
	LastSQLError        string
	MasterLogFile       string
	ReadMasterLogPos    int64
	RelayMasterLogFile  string
	ExecMasterLogPos    int64
	RelayLogFile        string
	RelayLogPos         int64
}

type masterStatus struct {
	File     string
	Position int64
}

type commandPair struct {
	DumpCommand   string
	ImportCommand string
}

type notifier struct {
	enabled bool
	token   string
	chatID  string
	client  *http.Client
}

type monitor struct {
	cfg                      config
	masterDB                 *sql.DB
	slaveDB                  *sql.DB
	notifier                 *notifier
	prev                     incident
	havePrev                 bool
	unreachableSince         time.Time
	unreachableAlertSent     bool
	lastConservativeRecovery string
	lastFullRebuildSignature string
}

type tickMonitor interface {
	tick(context.Context)
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	cfg, err := loadConfig()
	if err != nil {
		log.Fatal(err)
	}

	n := newNotifier(cfg.TelegramToken, cfg.TelegramChatID)

	var monitors []tickMonitor

	if cfg.MariaDBEnabled {
		masterDB, err := openMySQLDB(cfg.MasterDSN)
		if err != nil {
			log.Fatalf("open MariaDB master DB handle: %v", err)
		}
		defer masterDB.Close()

		slaveDB, err := openMySQLDB(cfg.SlaveDSN)
		if err != nil {
			log.Fatalf("open MariaDB slave DB handle: %v", err)
		}
		defer slaveDB.Close()

		monitors = append(monitors, &monitor{
			cfg:      cfg,
			masterDB: masterDB,
			slaveDB:  slaveDB,
			notifier: n,
		})
	}

	if cfg.PostgresEnabled {
		primaryDB, err := openPostgresDB(cfg.PostgresPrimaryDSN)
		if err != nil {
			log.Fatalf("open PostgreSQL primary DB handle: %v", err)
		}
		defer primaryDB.Close()

		standbyDB, err := openPostgresDB(cfg.PostgresStandbyDSN)
		if err != nil {
			log.Fatalf("open PostgreSQL standby DB handle: %v", err)
		}
		defer standbyDB.Close()

		monitors = append(monitors, &postgresMonitor{
			cfg:       cfg,
			primaryDB: primaryDB,
			standbyDB: standbyDB,
			notifier:  n,
		})
	}

	log.Printf("starting mariadb-repmon: poll_interval=%s unreachable_alert_grace_period=%s mariadb_enabled=%t postgres_enabled=%t telegram_enabled=%t",
		cfg.PollInterval, cfg.UnreachableAlertGracePeriod, cfg.MariaDBEnabled, cfg.PostgresEnabled, n.enabled)
	if cfg.MariaDBEnabled && cfg.AllowReposition {
		log.Printf("warning: MariaDB forced replication reposition is enabled; this can hide data loss")
	}
	if cfg.MariaDBEnabled && cfg.AllowFullRebuild {
		log.Printf("warning: MariaDB automatic logical replica rebuild is enabled; this is destructive and replaces replica data from a fresh master dump")
	}
	if cfg.MariaDBEnabled && cfg.FullRebuildIncludeSystemDBs {
		log.Printf("warning: FULL_REBUILD_INCLUDE_SYSTEM_DATABASES=true is ignored; automatic rebuild always excludes mysql, information_schema, performance_schema, and sys")
	}
	if cfg.PostgresEnabled && strings.TrimSpace(cfg.PostgresRecoveryCommand) != "" {
		log.Printf("warning: PostgreSQL standby recovery command hook is enabled; repmon may restart or otherwise control the standby service")
	}
	if cfg.PostgresEnabled && cfg.PostgresAllowFullRebuild {
		log.Printf("warning: PostgreSQL automatic standby rebuild is enabled; this is destructive and expected to recreate the standby with pg_basebackup or an equivalent command")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	for {
		for _, current := range monitors {
			current.tick(ctx)
		}

		select {
		case <-ctx.Done():
			log.Printf("shutting down")
			return
		case <-time.After(cfg.PollInterval):
		}
	}
}

func loadConfig() (config, error) {
	cfg := config{
		MasterDSN:                  strings.TrimSpace(os.Getenv("MASTER_DSN")),
		SlaveDSN:                   strings.TrimSpace(os.Getenv("SLAVE_DSN")),
		FullRebuildTimeout:         defaultRebuildTimeout,
		FullRebuildDumpCommand:     strings.TrimSpace(os.Getenv("FULL_REBUILD_DUMP_COMMAND")),
		FullRebuildImportCommand:   strings.TrimSpace(os.Getenv("FULL_REBUILD_IMPORT_COMMAND")),
		PostgresPrimaryDSN:         strings.TrimSpace(firstNonEmptyEnv("POSTGRES_PRIMARY_DSN", "POSTGRES_MASTER_DSN")),
		PostgresStandbyDSN:         strings.TrimSpace(firstNonEmptyEnv("POSTGRES_STANDBY_DSN", "POSTGRES_SLAVE_DSN")),
		PostgresRecoveryCommand:    strings.TrimSpace(os.Getenv("POSTGRES_RECOVERY_COMMAND")),
		PostgresFullRebuildTimeout: defaultRebuildTimeout,
		PostgresFullRebuildCommand: strings.TrimSpace(os.Getenv("POSTGRES_FULL_REBUILD_COMMAND")),
		TelegramToken:              strings.TrimSpace(os.Getenv("TELEGRAM_BOT_TOKEN")),
		TelegramChatID:             strings.TrimSpace(os.Getenv("TELEGRAM_CHAT_ID")),
	}

	if cfg.MasterDSN != "" || cfg.SlaveDSN != "" {
		if cfg.MasterDSN == "" {
			return config{}, errors.New("MASTER_DSN missing")
		}
		if cfg.SlaveDSN == "" {
			return config{}, errors.New("SLAVE_DSN missing")
		}
		cfg.MariaDBEnabled = true
	}
	if cfg.PostgresPrimaryDSN != "" || cfg.PostgresStandbyDSN != "" {
		if cfg.PostgresPrimaryDSN == "" {
			return config{}, errors.New("POSTGRES_PRIMARY_DSN missing")
		}
		if cfg.PostgresStandbyDSN == "" {
			return config{}, errors.New("POSTGRES_STANDBY_DSN missing")
		}
		cfg.PostgresEnabled = true
	}
	if !cfg.MariaDBEnabled && !cfg.PostgresEnabled {
		return config{}, errors.New("no replication engines configured; set MASTER_DSN/SLAVE_DSN and/or POSTGRES_PRIMARY_DSN/POSTGRES_STANDBY_DSN")
	}

	pollRaw := strings.TrimSpace(os.Getenv("POLL_INTERVAL_SECONDS"))
	if pollRaw == "" {
		cfg.PollInterval = defaultPollInterval
	} else {
		seconds, err := strconv.Atoi(pollRaw)
		if err != nil || seconds <= 0 {
			return config{}, fmt.Errorf("invalid POLL_INTERVAL_SECONDS: %q", pollRaw)
		}
		cfg.PollInterval = time.Duration(seconds) * time.Second
	}

	unreachableGraceRaw := strings.TrimSpace(os.Getenv("UNREACHABLE_ALERT_GRACE_PERIOD_SECONDS"))
	if unreachableGraceRaw == "" {
		cfg.UnreachableAlertGracePeriod = 0
	} else {
		seconds, err := strconv.Atoi(unreachableGraceRaw)
		if err != nil || seconds < 0 {
			return config{}, fmt.Errorf("invalid UNREACHABLE_ALERT_GRACE_PERIOD_SECONDS: %q", unreachableGraceRaw)
		}
		cfg.UnreachableAlertGracePeriod = time.Duration(seconds) * time.Second
	}

	if cfg.MariaDBEnabled {
		allowRaw := strings.TrimSpace(os.Getenv("ALLOW_REPOSITION"))
		if allowRaw == "" {
			cfg.AllowReposition = false
		} else {
			allow, err := strconv.ParseBool(allowRaw)
			if err != nil {
				return config{}, fmt.Errorf("invalid ALLOW_REPOSITION: %q", allowRaw)
			}
			cfg.AllowReposition = allow
		}

		allowRebuildRaw := strings.TrimSpace(os.Getenv("ALLOW_FULL_REBUILD"))
		if allowRebuildRaw == "" {
			cfg.AllowFullRebuild = false
		} else {
			allow, err := strconv.ParseBool(allowRebuildRaw)
			if err != nil {
				return config{}, fmt.Errorf("invalid ALLOW_FULL_REBUILD: %q", allowRebuildRaw)
			}
			cfg.AllowFullRebuild = allow
		}

		rebuildTimeoutRaw := strings.TrimSpace(os.Getenv("FULL_REBUILD_TIMEOUT_MINUTES"))
		if rebuildTimeoutRaw != "" {
			minutes, err := strconv.Atoi(rebuildTimeoutRaw)
			if err != nil || minutes <= 0 {
				return config{}, fmt.Errorf("invalid FULL_REBUILD_TIMEOUT_MINUTES: %q", rebuildTimeoutRaw)
			}
			cfg.FullRebuildTimeout = time.Duration(minutes) * time.Minute
		}

		includeSystemRaw := strings.TrimSpace(os.Getenv("FULL_REBUILD_INCLUDE_SYSTEM_DATABASES"))
		if includeSystemRaw == "" {
			cfg.FullRebuildIncludeSystemDBs = false
		} else {
			includeSystem, err := strconv.ParseBool(includeSystemRaw)
			if err != nil {
				return config{}, fmt.Errorf("invalid FULL_REBUILD_INCLUDE_SYSTEM_DATABASES: %q", includeSystemRaw)
			}
			cfg.FullRebuildIncludeSystemDBs = includeSystem
		}
	}

	if cfg.PostgresEnabled {
		postgresAllowRebuildRaw := strings.TrimSpace(os.Getenv("POSTGRES_ALLOW_FULL_REBUILD"))
		if postgresAllowRebuildRaw == "" {
			cfg.PostgresAllowFullRebuild = false
		} else {
			allow, err := strconv.ParseBool(postgresAllowRebuildRaw)
			if err != nil {
				return config{}, fmt.Errorf("invalid POSTGRES_ALLOW_FULL_REBUILD: %q", postgresAllowRebuildRaw)
			}
			cfg.PostgresAllowFullRebuild = allow
		}

		postgresRebuildTimeoutRaw := strings.TrimSpace(os.Getenv("POSTGRES_FULL_REBUILD_TIMEOUT_MINUTES"))
		if postgresRebuildTimeoutRaw != "" {
			minutes, err := strconv.Atoi(postgresRebuildTimeoutRaw)
			if err != nil || minutes <= 0 {
				return config{}, fmt.Errorf("invalid POSTGRES_FULL_REBUILD_TIMEOUT_MINUTES: %q", postgresRebuildTimeoutRaw)
			}
			cfg.PostgresFullRebuildTimeout = time.Duration(minutes) * time.Minute
		}

		if cfg.PostgresAllowFullRebuild && cfg.PostgresFullRebuildCommand == "" {
			return config{}, errors.New("POSTGRES_ALLOW_FULL_REBUILD=true but POSTGRES_FULL_REBUILD_COMMAND is missing")
		}
	}

	return cfg, nil
}

func firstNonEmptyEnv(keys ...string) string {
	for _, key := range keys {
		value := strings.TrimSpace(os.Getenv(key))
		if value != "" {
			return value
		}
	}
	return ""
}

func openMySQLDB(dsn string) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	tuneDBHandle(db)
	return db, nil
}

func openPostgresDB(dsn string) (*sql.DB, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	tuneDBHandle(db)
	return db, nil
}

func tuneDBHandle(db *sql.DB) {
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetMaxIdleConns(2)
	db.SetMaxOpenConns(4)
}

func newNotifier(token, chatID string) *notifier {
	return &notifier{
		enabled: token != "" && chatID != "",
		token:   token,
		chatID:  chatID,
		client: &http.Client{
			Timeout: telegramTimeout,
		},
	}
}

func (m *monitor) tick(ctx context.Context) {
	next := m.runOnce(ctx, m.prev, m.havePrev)
	m.prev = next
	m.havePrev = true
}

func (m *monitor) runOnce(ctx context.Context, prev incident, havePrev bool) incident {
	current := m.observe(ctx)

	switch current.Kind {
	case incidentUnreachable:
		m.lastConservativeRecovery = ""
		m.lastFullRebuildSignature = ""
		if m.unreachableSince.IsZero() {
			m.unreachableSince = time.Now()
		}

		log.Printf("cannot read slave status: %v", current.Err)
		if m.shouldNotifyUnreachable() {
			m.notify(ctx, fmt.Sprintf("MariaDB replication monitor cannot read slave status.\nError: %v", current.Err))
			m.unreachableAlertSent = true
		} else if !m.unreachableAlertSent {
			remaining := m.cfg.UnreachableAlertGracePeriod - time.Since(m.unreachableSince)
			if remaining < 0 {
				remaining = 0
			}
			if m.cfg.UnreachableAlertGracePeriod > 0 {
				log.Printf("unreachable alert suppressed during grace period, remaining=%s", remaining.Round(time.Second))
			}
		}
		return current

	case incidentHealthy:
		wasUnreachableAlerted := m.unreachableAlertSent
		m.resetUnreachableTracking()
		m.lastConservativeRecovery = ""
		m.lastFullRebuildSignature = ""
		if havePrev {
			switch prev.Kind {
			case incidentBroken:
				log.Printf("replication recovered without local recovery action")
				m.notify(ctx, fmt.Sprintf("MariaDB replication recovered.\n%s", current.Summary))
			case incidentUnreachable:
				log.Printf("slave DB reachable again and replication is healthy")
				if wasUnreachableAlerted {
					m.notify(ctx, fmt.Sprintf("MariaDB slave DB reachable again.\nReplication is healthy.\n%s", current.Summary))
				}
			}
		}
		return current

	case incidentBroken:
		wasUnreachableAlerted := m.unreachableAlertSent
		m.resetUnreachableTracking()
		if !havePrev {
			log.Printf("replication broken:\n%s", current.Summary)
			m.notify(ctx, fmt.Sprintf("MariaDB replication broken.\n%s", current.Summary))
		} else {
			switch prev.Kind {
			case incidentHealthy:
				log.Printf("replication broken:\n%s", current.Summary)
				m.notify(ctx, fmt.Sprintf("MariaDB replication broken.\n%s", current.Summary))
			case incidentBroken:
				if prev.Signature != current.Signature {
					log.Printf("replication problem changed:\n%s", current.Summary)
					m.notify(ctx, fmt.Sprintf("MariaDB replication problem changed.\n%s", current.Summary))
				} else {
					log.Printf("replication still broken, retrying recovery")
				}
			case incidentUnreachable:
				log.Printf("slave DB reachable again, but replication is broken:\n%s", current.Summary)
				if wasUnreachableAlerted {
					m.notify(ctx, fmt.Sprintf("MariaDB slave DB reachable again, but replication is broken.\n%s", current.Summary))
				}
			}
		}

		if current.Status != nil && current.Status.isTransientConnecting() {
			log.Printf("replication IO thread is still connecting; deferring recovery until the state settles")
			return current
		}
		if current.Status != nil && current.Status.shouldRebuildFromNotFoundSQL() {
			if !m.cfg.AllowFullRebuild {
				log.Printf("sql data divergence detected, but ALLOW_FULL_REBUILD=false; skipping conservative recovery")
				return current
			}
			if m.lastFullRebuildSignature == current.Signature {
				log.Printf("automatic full rebuild already attempted for this SQL-divergence incident; waiting for state change")
				return current
			}

			log.Printf("attempting automatic logical replica rebuild from master dump: %s", current.Status.fullRebuildReason())
			rebuildState, recovered, err := m.tryFullRebuild(ctx, current.Signature)
			if err != nil {
				log.Printf("full rebuild attempt failed: %v", err)
				return current
			}
			if recovered {
				log.Printf("replication recovered after full rebuild")
				m.notify(ctx, fmt.Sprintf("MariaDB replication recovered after logical replica rebuild.\n%s", rebuildState.Summary))
				return rebuildState
			}
			log.Printf("replication still broken after full rebuild attempt:\n%s", rebuildState.Summary)
			return rebuildState
		}
		if current.Status != nil && current.Status.hasSQLThreadError() && m.lastConservativeRecovery == current.Signature {
			log.Printf("conservative recovery already attempted for this SQL-error incident; waiting for state change")
			return current
		}
		if current.Status != nil && current.Status.hasSQLThreadError() {
			m.lastConservativeRecovery = current.Signature
		}

		finalState, recovered, err := m.tryRecovery(ctx, current.Status)
		if err != nil {
			log.Printf("recovery attempt failed: %v", err)
			return current
		}
		if recovered {
			log.Printf("replication recovered after recovery action")
			m.notify(ctx, fmt.Sprintf("MariaDB replication recovered.\n%s", finalState.Summary))
			return finalState
		}
		log.Printf("replication still broken after recovery attempt:\n%s", finalState.Summary)

		// Keep notification dedupe keyed to the regular poll observation, not
		// the immediate post-recovery recheck. The recheck can briefly land in a
		// transitional broken state and otherwise trigger repeated "problem
		// changed" alerts on every cycle.
		return current

	default:
		log.Printf("unexpected incident kind %q", current.Kind)
		return current
	}
}

func (m *monitor) observe(ctx context.Context) incident {
	status, err := m.readSlaveStatus(ctx)
	if err != nil {
		if errors.Is(err, errNoSlaveStatus) {
			summary := "SHOW SLAVE STATUS returned no rows. Replication may not be configured on the slave."
			return incident{
				Kind:      incidentBroken,
				Signature: "broken:no-slave-status",
				Summary:   summary,
			}
		}
		return incident{
			Kind:      incidentUnreachable,
			Signature: "unreachable",
			Err:       err,
		}
	}

	if status.isHealthy() {
		return incident{
			Kind:      incidentHealthy,
			Signature: "healthy",
			Summary:   status.summary(),
			Status:    status,
		}
	}

	return incident{
		Kind:      incidentBroken,
		Signature: status.signature(),
		Summary:   status.summary(),
		Status:    status,
	}
}

func (m *monitor) tryRecovery(ctx context.Context, status *slaveStatus) (incident, bool, error) {
	if status == nil {
		return incident{
			Kind:      incidentBroken,
			Signature: "broken:no-slave-status",
			Summary:   "SHOW SLAVE STATUS returned no rows. Recovery skipped.",
		}, false, nil
	}

	recoveryCtx, cancel := context.WithTimeout(ctx, recoveryTimeout)
	defer cancel()

	log.Printf("attempting conservative recovery: STOP SLAVE / START SLAVE")
	if err := m.execSlave(recoveryCtx, "STOP SLAVE"); err != nil {
		return incident{}, false, fmt.Errorf("STOP SLAVE: %w", err)
	}
	if err := m.execSlave(recoveryCtx, "START SLAVE"); err != nil {
		return incident{}, false, fmt.Errorf("START SLAVE: %w", err)
	}

	updated, err := m.waitForRecoveryStatus(recoveryCtx, "STOP SLAVE / START SLAVE")
	if err != nil {
		return incident{}, false, err
	}
	if updated.isHealthy() {
		return incident{
			Kind:      incidentHealthy,
			Signature: "healthy",
			Summary:   updated.summary(),
			Status:    updated,
		}, true, nil
	}

	if m.cfg.AllowReposition && updated.shouldForceReposition() {
		log.Printf("attempting forced reposition to master's current binlog coordinates")
		repositioned, err := m.forceReposition(recoveryCtx)
		if err != nil {
			return incident{}, false, err
		}
		if repositioned.isHealthy() {
			return incident{
				Kind:      incidentHealthy,
				Signature: "healthy",
				Summary:   repositioned.summary(),
				Status:    repositioned,
			}, true, nil
		}
		return incident{
			Kind:      incidentBroken,
			Signature: repositioned.signature(),
			Summary:   repositioned.summary(),
			Status:    repositioned,
		}, false, nil
	}

	if !m.cfg.AllowReposition && updated.shouldForceReposition() {
		log.Printf("forced reposition skipped because ALLOW_REPOSITION=false")
	}

	if m.cfg.AllowFullRebuild && updated.shouldAutoFullRebuild() {
		if m.lastFullRebuildSignature == status.signature() {
			log.Printf("automatic full rebuild already attempted for this incident; skipping")
		} else {
			log.Printf("attempting automatic logical replica rebuild from master dump: %s", updated.fullRebuildReason())
			rebuildState, recovered, err := m.tryFullRebuild(ctx, status.signature())
			if err != nil {
				return incident{}, false, err
			}
			if recovered {
				return rebuildState, true, nil
			}
			return rebuildState, false, nil
		}
	}

	return incident{
		Kind:      incidentBroken,
		Signature: updated.signature(),
		Summary:   updated.summary(),
		Status:    updated,
	}, false, nil
}

func (m *monitor) forceReposition(ctx context.Context) (*slaveStatus, error) {
	masterStatus, err := m.readMasterStatus(ctx)
	if err != nil {
		return nil, fmt.Errorf("read master status: %w", err)
	}
	if !safeBinlogFile.MatchString(masterStatus.File) {
		return nil, fmt.Errorf("unsafe master binlog filename %q", masterStatus.File)
	}

	log.Printf("forced reposition target: %s:%d", masterStatus.File, masterStatus.Position)

	if err := m.execSlave(ctx, "STOP SLAVE"); err != nil {
		return nil, fmt.Errorf("STOP SLAVE before CHANGE MASTER TO: %w", err)
	}

	changeMaster := fmt.Sprintf(
		"CHANGE MASTER TO MASTER_LOG_FILE='%s', MASTER_LOG_POS=%d",
		masterStatus.File,
		masterStatus.Position,
	)
	if err := m.execSlave(ctx, changeMaster); err != nil {
		return nil, fmt.Errorf("CHANGE MASTER TO: %w", err)
	}
	if err := m.execSlave(ctx, "START SLAVE"); err != nil {
		return nil, fmt.Errorf("START SLAVE after CHANGE MASTER TO: %w", err)
	}

	return m.waitForRecoveryStatus(ctx, "CHANGE MASTER TO")
}

func (m *monitor) tryFullRebuild(ctx context.Context, incidentSignature string) (incident, bool, error) {
	m.lastFullRebuildSignature = incidentSignature

	rebuildCtx, cancel := context.WithTimeout(ctx, m.cfg.FullRebuildTimeout)
	defer cancel()

	commands, err := resolveLogicalRebuildCommands(m.cfg.FullRebuildDumpCommand, m.cfg.FullRebuildImportCommand)
	if err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild could not start.\nError: %v", err))
		return incident{}, false, err
	}

	masterDatabases, err := m.listRebuildDatabases(rebuildCtx, m.masterDB)
	if err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed before dump.\nError: %v", err))
		return incident{}, false, fmt.Errorf("list master databases: %w", err)
	}
	if len(masterDatabases) == 0 {
		err := errors.New("no databases selected for logical rebuild")
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed before dump.\nError: %v", err))
		return incident{}, false, err
	}

	slaveDatabases, err := m.listRebuildDatabases(rebuildCtx, m.slaveDB)
	if err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed before import.\nError: %v", err))
		return incident{}, false, fmt.Errorf("list slave databases: %w", err)
	}

	log.Printf("starting automatic logical replica rebuild: dump_command=%s import_command=%s databases=%d include_system_databases=%t",
		commands.DumpCommand, commands.ImportCommand, len(masterDatabases), m.cfg.FullRebuildIncludeSystemDBs)
	m.notify(ctx, fmt.Sprintf(
		"MariaDB replication monitor is starting an automatic logical replica rebuild from the master.\nDatabases selected: %d\nInclude system databases: %t\nThis replaces replica data from a fresh master dump.",
		len(masterDatabases),
		m.cfg.FullRebuildIncludeSystemDBs,
	))

	masterDefaults, err := writeClientDefaultsFile(m.cfg.MasterDSN)
	if err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed before dump.\nError: %v", err))
		return incident{}, false, fmt.Errorf("write master client defaults file: %w", err)
	}
	defer os.Remove(masterDefaults)

	slaveDefaults, err := writeClientDefaultsFile(m.cfg.SlaveDSN)
	if err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed before import.\nError: %v", err))
		return incident{}, false, fmt.Errorf("write slave client defaults file: %w", err)
	}
	defer os.Remove(slaveDefaults)

	dumpFile, err := os.CreateTemp("", "mariadb-repmon-rebuild-*.sql")
	if err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed before dump.\nError: %v", err))
		return incident{}, false, fmt.Errorf("create temporary dump file: %w", err)
	}
	dumpPath := dumpFile.Name()
	dumpFile.Close()
	defer os.Remove(dumpPath)

	if err := runLogicalDump(rebuildCtx, commands.DumpCommand, masterDefaults, dumpPath, masterDatabases); err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed during dump.\nError: %v", err))
		return incident{}, false, err
	}

	coords, err := parseMasterDataFromDump(dumpPath)
	if err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed after dump.\nError: %v", err))
		return incident{}, false, fmt.Errorf("parse dump replication coordinates: %w", err)
	}
	if !safeBinlogFile.MatchString(coords.File) {
		err := fmt.Errorf("unsafe dump binlog filename %q", coords.File)
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed after dump.\nError: %v", err))
		return incident{}, false, err
	}

	if err := m.execSlave(rebuildCtx, "STOP SLAVE"); err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed before import.\nError: %v", err))
		return incident{}, false, fmt.Errorf("STOP SLAVE before rebuild import: %w", err)
	}

	if err := m.dropReplicaDatabases(rebuildCtx, masterDatabases, slaveDatabases); err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed while cleaning replica databases.\nError: %v", err))
		return incident{}, false, err
	}

	if err := runLogicalImport(rebuildCtx, commands.ImportCommand, slaveDefaults, dumpPath); err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed during import.\nError: %v", err))
		return incident{}, false, err
	}

	changeMaster := fmt.Sprintf(
		"CHANGE MASTER TO MASTER_LOG_FILE='%s', MASTER_LOG_POS=%d",
		coords.File,
		coords.Position,
	)
	if err := m.execSlave(rebuildCtx, changeMaster); err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed while updating replication coordinates.\nError: %v", err))
		return incident{}, false, fmt.Errorf("CHANGE MASTER TO after rebuild import: %w", err)
	}
	if err := m.execSlave(rebuildCtx, "START SLAVE"); err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild failed while starting replication.\nError: %v", err))
		return incident{}, false, fmt.Errorf("START SLAVE after rebuild import: %w", err)
	}

	status, err := m.waitForRecoveryStatus(rebuildCtx, "logical rebuild")
	if err != nil {
		m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild could not verify replication state.\nError: %v", err))
		return incident{}, false, err
	}
	if status.isHealthy() {
		return incident{
			Kind:      incidentHealthy,
			Signature: "healthy",
			Summary:   status.summary(),
			Status:    status,
		}, true, nil
	}

	m.notify(ctx, fmt.Sprintf("MariaDB automatic logical replica rebuild completed, but replication is still broken.\n%s", status.summary()))
	return incident{
		Kind:      incidentBroken,
		Signature: status.signature(),
		Summary:   status.summary(),
		Status:    status,
	}, false, nil
}

func (m *monitor) listRebuildDatabases(ctx context.Context, db *sql.DB) ([]string, error) {
	databases, err := queryStringColumn(ctx, db, "SHOW DATABASES")
	if err != nil {
		return nil, err
	}

	filtered := make([]string, 0, len(databases))
	for _, database := range databases {
		if isSystemDatabase(database) {
			continue
		}
		filtered = append(filtered, database)
	}
	sort.Strings(filtered)
	return filtered, nil
}

func (m *monitor) dropReplicaDatabases(ctx context.Context, masterDatabases, slaveDatabases []string) error {
	masterSet := make(map[string]struct{}, len(masterDatabases))
	for _, database := range masterDatabases {
		masterSet[database] = struct{}{}
	}

	var toDrop []string
	for _, database := range slaveDatabases {
		if _, ok := masterSet[database]; ok {
			continue
		}
		toDrop = append(toDrop, database)
	}

	sort.Strings(toDrop)
	for _, database := range toDrop {
		log.Printf("dropping replica database not present on master dump: %s", database)
		if err := m.execSlave(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS %s", quoteIdentifier(database))); err != nil {
			return fmt.Errorf("drop replica database %s: %w", database, err)
		}
	}

	return nil
}

func (m *monitor) waitForRecoveryStatus(ctx context.Context, action string) (*slaveStatus, error) {
	deadline := time.Now().Add(recoverySettleTimeout)
	var last *slaveStatus

	for {
		status, err := m.readSlaveStatus(ctx)
		if err != nil {
			return nil, fmt.Errorf("re-read slave status after %s: %w", action, err)
		}
		last = status

		if status.isHealthy() {
			return status, nil
		}
		if !status.isTransientConnecting() {
			return status, nil
		}
		if time.Now().After(deadline) {
			log.Printf("replication still in transient connecting state after %s settle timeout", action)
			return status, nil
		}

		select {
		case <-ctx.Done():
			if last != nil {
				return last, nil
			}
			return nil, ctx.Err()
		case <-time.After(recoveryPollInterval):
		}
	}
}

func (m *monitor) readSlaveStatus(ctx context.Context) (*slaveStatus, error) {
	statusCtx, cancel := context.WithTimeout(ctx, slaveStatusTimeout)
	defer cancel()

	row, err := querySingleRow(statusCtx, m.slaveDB, "SHOW SLAVE STATUS")
	if err != nil {
		if errors.Is(err, errNoRows) {
			return nil, errNoSlaveStatus
		}
		return nil, err
	}
	return parseSlaveStatus(row), nil
}

func (m *monitor) readMasterStatus(ctx context.Context) (*masterStatus, error) {
	statusCtx, cancel := context.WithTimeout(ctx, slaveStatusTimeout)
	defer cancel()

	row, err := querySingleRow(statusCtx, m.masterDB, "SHOW MASTER STATUS")
	if err != nil {
		if errors.Is(err, errNoRows) {
			return nil, errors.New("SHOW MASTER STATUS returned no rows")
		}
		return nil, err
	}

	file := getString(row, "File")
	if file == "" {
		return nil, errors.New("SHOW MASTER STATUS returned empty File")
	}
	position, err := getInt(row, "Position")
	if err != nil {
		return nil, fmt.Errorf("invalid master binlog position: %w", err)
	}
	return &masterStatus{
		File:     file,
		Position: position,
	}, nil
}

func (m *monitor) execSlave(ctx context.Context, query string) error {
	_, err := m.slaveDB.ExecContext(ctx, query)
	return err
}

func (m *monitor) notify(ctx context.Context, text string) {
	if !m.notifier.enabled {
		return
	}
	if err := m.notifier.send(ctx, text); err != nil {
		log.Printf("telegram notification failed: %v", err)
	}
}

func (m *monitor) shouldNotifyUnreachable() bool {
	if m.unreachableAlertSent {
		return false
	}
	if m.cfg.UnreachableAlertGracePeriod <= 0 {
		return true
	}
	if m.unreachableSince.IsZero() {
		return false
	}
	return time.Since(m.unreachableSince) >= m.cfg.UnreachableAlertGracePeriod
}

func (m *monitor) resetUnreachableTracking() {
	m.unreachableSince = time.Time{}
	m.unreachableAlertSent = false
}

func (n *notifier) send(ctx context.Context, text string) error {
	if !n.enabled {
		return nil
	}

	sendCtx, cancel := context.WithTimeout(ctx, telegramTimeout)
	defer cancel()

	form := url.Values{}
	form.Set("chat_id", n.chatID)
	form.Set("text", text)

	endpoint := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", n.token)
	req, err := http.NewRequestWithContext(sendCtx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := n.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 == 2 {
		io.Copy(io.Discard, io.LimitReader(resp.Body, httpResponseBodyLimit))
		return nil
	}

	body, _ := io.ReadAll(io.LimitReader(resp.Body, httpResponseBodyLimit))
	return fmt.Errorf("telegram API returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
}

func querySingleRow(ctx context.Context, db *sql.DB, query string) (map[string]*string, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, errNoRows
	}

	rawValues := make([]sql.RawBytes, len(columns))
	scanTargets := make([]any, len(columns))
	for i := range columns {
		scanTargets[i] = &rawValues[i]
	}

	if err := rows.Scan(scanTargets...); err != nil {
		return nil, err
	}

	row := make(map[string]*string, len(columns))
	for i, col := range columns {
		if rawValues[i] == nil {
			row[col] = nil
			continue
		}
		value := string(rawValues[i])
		row[col] = &value
	}

	return row, nil
}

func queryStringColumn(ctx context.Context, db *sql.DB, query string) ([]string, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		values = append(values, strings.TrimSpace(value))
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}
	return values, nil
}

func parseSlaveStatus(row map[string]*string) *slaveStatus {
	return &slaveStatus{
		SlaveIORunning:      getString(row, "Slave_IO_Running"),
		SlaveSQLRunning:     getString(row, "Slave_SQL_Running"),
		SlaveIOState:        getString(row, "Slave_IO_State"),
		SecondsBehindMaster: getNullableInt(row, "Seconds_Behind_Master"),
		LastIOErrno:         getIntOrZero(row, "Last_IO_Errno"),
		LastIOError:         getString(row, "Last_IO_Error"),
		LastSQLErrno:        getIntOrZero(row, "Last_SQL_Errno"),
		LastSQLError:        getString(row, "Last_SQL_Error"),
		MasterLogFile:       getString(row, "Master_Log_File"),
		ReadMasterLogPos:    getIntOrZero(row, "Read_Master_Log_Pos"),
		RelayMasterLogFile:  getString(row, "Relay_Master_Log_File"),
		ExecMasterLogPos:    getIntOrZero(row, "Exec_Master_Log_Pos"),
		RelayLogFile:        getString(row, "Relay_Log_File"),
		RelayLogPos:         getIntOrZero(row, "Relay_Log_Pos"),
	}
}

func (s *slaveStatus) isHealthy() bool {
	return strings.EqualFold(s.SlaveIORunning, "Yes") &&
		strings.EqualFold(s.SlaveSQLRunning, "Yes") &&
		s.LastSQLErrno == 0
}

func (s *slaveStatus) isTransientConnecting() bool {
	return strings.EqualFold(s.SlaveIORunning, "Connecting") &&
		strings.EqualFold(s.SlaveSQLRunning, "Yes") &&
		s.LastIOErrno == 0 &&
		strings.TrimSpace(s.LastIOError) == ""
}

func (s *slaveStatus) hasSQLThreadError() bool {
	return !strings.EqualFold(s.SlaveSQLRunning, "Yes") || s.LastSQLErrno != 0
}

func (s *slaveStatus) shouldAutoFullRebuild() bool {
	return s.shouldForceReposition() || s.shouldRebuildFromNotFoundSQL()
}

func (s *slaveStatus) shouldRebuildFromNotFoundSQL() bool {
	if s.LastSQLErrno == 1032 || s.LastSQLErrno == 1062 {
		return true
	}

	lastSQLError := strings.ToLower(strings.TrimSpace(s.LastSQLError))
	if lastSQLError == "" {
		return false
	}

	return strings.Contains(lastSQLError, "ha_err_key_not_found") ||
		strings.Contains(lastSQLError, "can't find record") ||
		strings.Contains(lastSQLError, "ha_err_found_dupp_key") ||
		strings.Contains(lastSQLError, "duplicate entry")
}

func (s *slaveStatus) fullRebuildReason() string {
	switch {
	case s.shouldForceReposition():
		return "impossible-position replication failure"
	case s.shouldRebuildFromNotFoundSQL():
		return "sql data divergence with missing row or duplicate key"
	default:
		return "unknown"
	}
}

func (s *slaveStatus) shouldForceReposition() bool {
	if strings.EqualFold(s.SlaveIORunning, "Yes") {
		return false
	}
	if s.LastIOErrno == 1236 {
		return true
	}
	return strings.Contains(strings.ToLower(s.LastIOError), "impossible position")
}

func (s *slaveStatus) signature() string {
	if s.hasSQLThreadError() {
		return strings.Join([]string{
			"sql",
			strconv.FormatInt(s.LastSQLErrno, 10),
			normalizeForSignature(s.LastSQLError),
			strings.TrimSpace(s.RelayMasterLogFile),
			strconv.FormatInt(s.ExecMasterLogPos, 10),
			strings.TrimSpace(s.RelayLogFile),
			strconv.FormatInt(s.RelayLogPos, 10),
		}, "|")
	}

	if s.shouldForceReposition() {
		return strings.Join([]string{
			"io",
			strconv.FormatInt(s.LastIOErrno, 10),
			normalizeForSignature(s.LastIOError),
			strings.TrimSpace(s.MasterLogFile),
			strconv.FormatInt(s.ReadMasterLogPos, 10),
		}, "|")
	}

	parts := []string{
		strings.ToUpper(strings.TrimSpace(s.SlaveIORunning)),
		strings.ToUpper(strings.TrimSpace(s.SlaveSQLRunning)),
		strconv.FormatInt(s.LastIOErrno, 10),
		normalizeForSignature(s.LastIOError),
		strconv.FormatInt(s.LastSQLErrno, 10),
		normalizeForSignature(s.LastSQLError),
		strings.TrimSpace(s.MasterLogFile),
		strings.TrimSpace(s.RelayMasterLogFile),
		strconv.FormatInt(s.ReadMasterLogPos, 10),
		strconv.FormatInt(s.ExecMasterLogPos, 10),
	}
	return strings.Join(parts, "|")
}

func (s *slaveStatus) summary() string {
	lines := []string{
		fmt.Sprintf("Slave_IO_Running: %s", blankAsUnknown(s.SlaveIORunning)),
		fmt.Sprintf("Slave_SQL_Running: %s", blankAsUnknown(s.SlaveSQLRunning)),
		fmt.Sprintf("Slave_IO_State: %s", blankAsUnknown(s.SlaveIOState)),
		fmt.Sprintf("Seconds_Behind_Master: %s", formatNullableInt(s.SecondsBehindMaster)),
		fmt.Sprintf("Last_IO_Errno: %d", s.LastIOErrno),
		fmt.Sprintf("Last_IO_Error: %s", blankAsNone(s.LastIOError)),
		fmt.Sprintf("Last_SQL_Errno: %d", s.LastSQLErrno),
		fmt.Sprintf("Last_SQL_Error: %s", blankAsNone(s.LastSQLError)),
		fmt.Sprintf("Master_Log_File: %s", blankAsUnknown(s.MasterLogFile)),
		fmt.Sprintf("Read_Master_Log_Pos: %d", s.ReadMasterLogPos),
		fmt.Sprintf("Relay_Master_Log_File: %s", blankAsUnknown(s.RelayMasterLogFile)),
		fmt.Sprintf("Exec_Master_Log_Pos: %d", s.ExecMasterLogPos),
		fmt.Sprintf("Relay_Log_File: %s", blankAsUnknown(s.RelayLogFile)),
		fmt.Sprintf("Relay_Log_Pos: %d", s.RelayLogPos),
	}
	return strings.Join(lines, "\n")
}

func getString(row map[string]*string, key string) string {
	value, ok := row[key]
	if !ok || value == nil {
		return ""
	}
	return strings.TrimSpace(*value)
}

func getInt(row map[string]*string, key string) (int64, error) {
	value := getString(row, key)
	if value == "" {
		return 0, fmt.Errorf("column %s is empty", key)
	}
	return strconv.ParseInt(value, 10, 64)
}

func getIntOrZero(row map[string]*string, key string) int64 {
	value := getString(row, key)
	if value == "" {
		return 0
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0
	}
	return parsed
}

func getNullableInt(row map[string]*string, key string) *int64 {
	value, ok := row[key]
	if !ok || value == nil {
		return nil
	}
	parsed, err := strconv.ParseInt(strings.TrimSpace(*value), 10, 64)
	if err != nil {
		return nil
	}
	return &parsed
}

func normalizeForSignature(s string) string {
	normalized := strings.ToLower(strings.Join(strings.Fields(strings.TrimSpace(s)), " "))
	if len(normalized) > 240 {
		return normalized[:240]
	}
	return normalized
}

func blankAsUnknown(s string) string {
	if strings.TrimSpace(s) == "" {
		return "unknown"
	}
	return s
}

func blankAsNone(s string) string {
	if strings.TrimSpace(s) == "" {
		return "(none)"
	}
	return s
}

func formatNullableInt(v *int64) string {
	if v == nil {
		return "NULL"
	}
	return strconv.FormatInt(*v, 10)
}

func resolveLogicalRebuildCommands(dumpOverride, importOverride string) (commandPair, error) {
	if dumpOverride != "" && importOverride != "" {
		dumpCommand, err := resolveCommandPath(dumpOverride)
		if err != nil {
			return commandPair{}, fmt.Errorf("resolve FULL_REBUILD_DUMP_COMMAND: %w", err)
		}
		importCommand, err := resolveCommandPath(importOverride)
		if err != nil {
			return commandPair{}, fmt.Errorf("resolve FULL_REBUILD_IMPORT_COMMAND: %w", err)
		}
		return commandPair{DumpCommand: dumpCommand, ImportCommand: importCommand}, nil
	}

	if dumpOverride != "" {
		dumpCommand, err := resolveCommandPath(dumpOverride)
		if err != nil {
			return commandPair{}, fmt.Errorf("resolve FULL_REBUILD_DUMP_COMMAND: %w", err)
		}
		importCandidates := []string{"/usr/local/bin/mariadb", "mariadb"}
		if strings.Contains(filepath.Base(dumpCommand), "mysqldump") {
			importCandidates = []string{"/usr/local/bin/mysql", "mysql", "/usr/local/bin/mariadb", "mariadb"}
		}
		importCommand, err := findFirstExecutable(importCandidates)
		if err != nil {
			return commandPair{}, fmt.Errorf("resolve import client for %s: %w", dumpCommand, err)
		}
		return commandPair{DumpCommand: dumpCommand, ImportCommand: importCommand}, nil
	}

	if importOverride != "" {
		importCommand, err := resolveCommandPath(importOverride)
		if err != nil {
			return commandPair{}, fmt.Errorf("resolve FULL_REBUILD_IMPORT_COMMAND: %w", err)
		}
		dumpCandidates := []string{"/usr/local/bin/mariadb-dump", "mariadb-dump"}
		if strings.Contains(filepath.Base(importCommand), "mysql") {
			dumpCandidates = []string{"/usr/local/bin/mysqldump", "mysqldump", "/usr/local/bin/mariadb-dump", "mariadb-dump"}
		}
		dumpCommand, err := findFirstExecutable(dumpCandidates)
		if err != nil {
			return commandPair{}, fmt.Errorf("resolve dump client for %s: %w", importCommand, err)
		}
		return commandPair{DumpCommand: dumpCommand, ImportCommand: importCommand}, nil
	}

	if dumpCommand, err := findFirstExecutable([]string{"/usr/local/bin/mariadb-dump", "mariadb-dump"}); err == nil {
		importCommand, importErr := findFirstExecutable([]string{"/usr/local/bin/mariadb", "mariadb"})
		if importErr == nil {
			return commandPair{DumpCommand: dumpCommand, ImportCommand: importCommand}, nil
		}
	}

	if dumpCommand, err := findFirstExecutable([]string{"/usr/local/bin/mysqldump", "mysqldump"}); err == nil {
		importCommand, importErr := findFirstExecutable([]string{"/usr/local/bin/mysql", "mysql", "/usr/local/bin/mariadb", "mariadb"})
		if importErr == nil {
			return commandPair{DumpCommand: dumpCommand, ImportCommand: importCommand}, nil
		}
	}

	return commandPair{}, errors.New("could not find a compatible dump/import client pair; set FULL_REBUILD_DUMP_COMMAND and FULL_REBUILD_IMPORT_COMMAND explicitly")
}

func resolveCommandPath(command string) (string, error) {
	if strings.TrimSpace(command) == "" {
		return "", errors.New("empty command")
	}
	return exec.LookPath(command)
}

func findFirstExecutable(candidates []string) (string, error) {
	for _, candidate := range candidates {
		path, err := resolveCommandPath(candidate)
		if err == nil {
			return path, nil
		}
	}
	return "", fmt.Errorf("not found: %s", strings.Join(candidates, ", "))
}

func writeClientDefaultsFile(dsn string) (string, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", err
	}

	var lines []string
	lines = append(lines, "[client]")
	if cfg.User != "" {
		lines = append(lines, "user="+optionFileValue(cfg.User))
	}
	if cfg.Passwd != "" {
		lines = append(lines, "password="+optionFileValue(cfg.Passwd))
	}

	switch cfg.Net {
	case "", "tcp":
		host, port, err := splitHostPortWithDefault(cfg.Addr, "127.0.0.1", "3306")
		if err != nil {
			return "", err
		}
		lines = append(lines, "host="+optionFileValue(host))
		lines = append(lines, "port="+optionFileValue(port))
	case "unix":
		if strings.TrimSpace(cfg.Addr) == "" {
			return "", errors.New("empty unix socket path in DSN")
		}
		lines = append(lines, "socket="+optionFileValue(cfg.Addr))
	default:
		return "", fmt.Errorf("unsupported DSN network %q for logical rebuild clients", cfg.Net)
	}

	file, err := os.CreateTemp("", "mariadb-repmon-client-*.cnf")
	if err != nil {
		return "", err
	}
	defer file.Close()

	if err := file.Chmod(0o600); err != nil {
		return "", err
	}
	if _, err := io.WriteString(file, strings.Join(lines, "\n")+"\n"); err != nil {
		return "", err
	}
	return file.Name(), nil
}

func optionFileValue(value string) string {
	replacer := strings.NewReplacer(`\`, `\\`, `"`, `\"`)
	return `"` + replacer.Replace(value) + `"`
}

func splitHostPortWithDefault(addr, defaultHost, defaultPort string) (string, string, error) {
	if strings.TrimSpace(addr) == "" {
		return defaultHost, defaultPort, nil
	}

	host, port, err := net.SplitHostPort(addr)
	if err == nil {
		if host == "" {
			host = defaultHost
		}
		if port == "" {
			port = defaultPort
		}
		return host, port, nil
	}

	if strings.Contains(err.Error(), "missing port in address") {
		return addr, defaultPort, nil
	}

	return "", "", err
}

func runLogicalDump(ctx context.Context, dumpCommand, defaultsFile, dumpPath string, databases []string) error {
	args := []string{
		"--defaults-extra-file=" + defaultsFile,
		"--single-transaction",
		"--master-data=2",
		"--quick",
		"--routines",
		"--events",
		"--triggers",
		"--hex-blob",
		"--skip-lock-tables",
		"--add-drop-database",
		"--databases",
	}
	args = append(args, databases...)

	outputFile, err := os.Create(dumpPath)
	if err != nil {
		return err
	}
	defer outputFile.Close()

	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, dumpCommand, args...)
	cmd.Stdout = outputFile
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s failed: %w: %s", filepath.Base(dumpCommand), err, summarizeOutput(stderr.String()))
	}

	return nil
}

func parseMasterDataFromDump(dumpPath string) (*masterStatus, error) {
	file, err := os.Open(dumpPath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	buffer := make([]byte, 0, 64*1024)
	scanner.Buffer(buffer, 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		matches := masterDataRegexp.FindStringSubmatch(line)
		if len(matches) != 3 {
			continue
		}

		position, err := strconv.ParseInt(matches[2], 10, 64)
		if err != nil {
			return nil, err
		}
		return &masterStatus{
			File:     matches[1],
			Position: position,
		}, nil
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return nil, errors.New("MASTER_LOG_FILE / MASTER_LOG_POS not found in dump header")
}

func runLogicalImport(ctx context.Context, importCommand, defaultsFile, dumpPath string) error {
	inputFile, err := os.Open(dumpPath)
	if err != nil {
		return err
	}
	defer inputFile.Close()

	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, importCommand, "--defaults-extra-file="+defaultsFile)
	cmd.Stdin = inputFile
	cmd.Stdout = io.Discard
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s failed: %w: %s", filepath.Base(importCommand), err, summarizeOutput(stderr.String()))
	}
	return nil
}

func summarizeOutput(output string) string {
	output = strings.TrimSpace(output)
	if output == "" {
		return "no additional output"
	}
	if len(output) > 600 {
		return output[:600]
	}
	return output
}

func isSystemDatabase(database string) bool {
	_, ok := systemDatabases[strings.ToLower(strings.TrimSpace(database))]
	return ok
}

func quoteIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}
