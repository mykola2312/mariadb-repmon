# Replication Monitor for FreeBSD

`mariadb-repmon` is a small Go daemon that runs on the primary host, watches replica health, attempts conservative recovery, and sends Telegram alerts without spamming.

The binary name stayed the same for compatibility, but it can now monitor:

- MariaDB classic file/position replication
- PostgreSQL 17 physical streaming replication
- both at the same time from one process

It is designed for FreeBSD and is intended to run under `rc.d` via `/usr/sbin/daemon`.

## Shared behavior

- The daemon polls forever and does not exit on temporary DB or network failures.
- It deduplicates Telegram alerts by incident state instead of sending one message every poll.
- It models three high-level states:
- `healthy`
- `broken`
- `unreachable`
- `UNREACHABLE_ALERT_GRACE_PERIOD_SECONDS` delays the Telegram unreachable alert until the replica has stayed unreadable for that long continuously.
- If `TELEGRAM_BOT_TOKEN` or `TELEGRAM_CHAT_ID` is missing, the daemon still runs and only logs locally.

## MariaDB behavior

- Healthy means `Slave_IO_Running=Yes` and `Slave_SQL_Running=Yes`.
- On breakage, the daemon logs the full `SHOW SLAVE STATUS` summary and sends one Telegram alert for that incident.
- Conservative recovery is `STOP SLAVE; START SLAVE;`.
- Forced reposition is only attempted when `ALLOW_REPOSITION=true` and the failure is the impossible-position class such as `Last_IO_Errno=1236`.
- Automatic logical rebuild is only attempted when `ALLOW_FULL_REBUILD=true`.
- MariaDB rebuild triggers are:
- impossible-position IO failures such as `1236`
- SQL missing-row divergence such as `1032`, `HA_ERR_KEY_NOT_FOUND`, or `Can't find record`
- SQL duplicate-row divergence such as `1062`, `HA_ERR_FOUND_DUPP_KEY`, or `Duplicate entry`
- The MariaDB rebuild path takes a fresh logical dump from the master, imports it into the replica, then runs `CHANGE MASTER TO MASTER_LOG_FILE=..., MASTER_LOG_POS=...`.
- Automatic MariaDB rebuild always excludes `mysql`, `information_schema`, `performance_schema`, and `sys`.
- The daemon never runs `SQL_SLAVE_SKIP_COUNTER`.

## PostgreSQL behavior

- PostgreSQL support assumes physical streaming replication to a standby.
- Healthy means:
- `pg_is_in_recovery() = true`
- `pg_stat_wal_receiver.status = streaming`
- The standby summary includes WAL receiver state plus receive/replay LSNs and computed replay lag bytes when the primary WAL LSN is readable.
- Conservative PostgreSQL recovery is:
- `SELECT pg_reload_conf()`
- optional `POSTGRES_RECOVERY_COMMAND` hook, typically a standby service restart over `ssh`
- PostgreSQL does not have a safe SQL equivalent to MariaDB `CHANGE MASTER TO`, so there is no auto-reposition feature.
- Automatic PostgreSQL rebuild is only attempted when:
- `POSTGRES_ALLOW_FULL_REBUILD=true`
- `POSTGRES_FULL_REBUILD_COMMAND` is configured
- the standby is still in recovery but WAL receiver state remains broken after conservative recovery
- PostgreSQL full rebuild is implemented as an external command hook because recreating a standby requires filesystem and service control. In practice this command should run `pg_basebackup` on the standby host, usually via `ssh`.

## Configuration

### Shared variables

```sh
POLL_INTERVAL_SECONDS='10'
UNREACHABLE_ALERT_GRACE_PERIOD_SECONDS='0'
TELEGRAM_BOT_TOKEN=''
TELEGRAM_CHAT_ID=''
```

### MariaDB variables

Enable MariaDB monitoring by setting both:

```sh
MASTER_DSN='root:MASTER_PASSWORD@tcp(127.0.0.1:3306)/?timeout=5s&readTimeout=5s&writeTimeout=5s'
SLAVE_DSN='root:SLAVE_PASSWORD@tcp(10.128.0.7:3306)/?timeout=5s&readTimeout=5s&writeTimeout=5s'
```

MariaDB-specific optional variables:

```sh
ALLOW_REPOSITION='false'
ALLOW_FULL_REBUILD='false'
FULL_REBUILD_TIMEOUT_MINUTES='120'
FULL_REBUILD_DUMP_COMMAND=''
FULL_REBUILD_IMPORT_COMMAND=''
FULL_REBUILD_INCLUDE_SYSTEM_DATABASES='false'
```

`FULL_REBUILD_INCLUDE_SYSTEM_DATABASES` is still parsed for compatibility but ignored. Automatic MariaDB rebuild always excludes system schemas.

### PostgreSQL variables

Enable PostgreSQL monitoring by setting both:

```sh
POSTGRES_PRIMARY_DSN='postgres://repmon:PRIMARY_PASSWORD@127.0.0.1:5432/postgres?sslmode=disable'
POSTGRES_STANDBY_DSN='postgres://repmon:STANDBY_PASSWORD@10.128.0.7:5432/postgres?sslmode=disable'
```

Accepted aliases:

- `POSTGRES_MASTER_DSN` as an alias for `POSTGRES_PRIMARY_DSN`
- `POSTGRES_SLAVE_DSN` as an alias for `POSTGRES_STANDBY_DSN`

PostgreSQL-specific optional variables:

```sh
POSTGRES_RECOVERY_COMMAND=''
POSTGRES_ALLOW_FULL_REBUILD='false'
POSTGRES_FULL_REBUILD_TIMEOUT_MINUTES='120'
POSTGRES_FULL_REBUILD_COMMAND=''
```

`POSTGRES_RECOVERY_COMMAND` is the conservative recovery hook. Typical value:

```sh
POSTGRES_RECOVERY_COMMAND='ssh replica1 service postgresql restart'
```

`POSTGRES_FULL_REBUILD_COMMAND` is the destructive standby recreation hook. A typical pattern is:

```sh
POSTGRES_FULL_REBUILD_COMMAND='ssh replica1 '\''service postgresql stop && rm -rf /var/db/postgres/data17 && pg_basebackup -h primary1 -p 5432 -U replicator -D /var/db/postgres/data17 -R -X stream && service postgresql start'\'''
```

Prefer `.pgpass` or another libpq credential mechanism on the standby host instead of embedding passwords in that command.

## Build

```sh
go mod tidy
go build -o mariadb-repmon .
```

## Install on FreeBSD

```sh
install -m 0755 mariadb-repmon /usr/local/sbin/mariadb-repmon
install -m 0755 rc.d/mariadb_repmon /usr/local/etc/rc.d/mariadb_repmon
install -m 0600 /dev/null /usr/local/etc/mariadb-repmon.env
chmod 0600 /usr/local/etc/mariadb-repmon.env
```

Example `/usr/local/etc/mariadb-repmon.env` with both engines enabled:

```sh
MASTER_DSN='root:MASTER_PASSWORD@tcp(127.0.0.1:3306)/?timeout=5s&readTimeout=5s&writeTimeout=5s'
SLAVE_DSN='root:SLAVE_PASSWORD@tcp(10.128.0.7:3306)/?timeout=5s&readTimeout=5s&writeTimeout=5s'

POSTGRES_PRIMARY_DSN='postgres://repmon:PRIMARY_PASSWORD@127.0.0.1:5432/postgres?sslmode=disable'
POSTGRES_STANDBY_DSN='postgres://repmon:STANDBY_PASSWORD@10.128.0.7:5432/postgres?sslmode=disable'

POLL_INTERVAL_SECONDS='10'
UNREACHABLE_ALERT_GRACE_PERIOD_SECONDS='300'

ALLOW_REPOSITION='false'
ALLOW_FULL_REBUILD='false'
FULL_REBUILD_TIMEOUT_MINUTES='120'
FULL_REBUILD_DUMP_COMMAND='/usr/local/bin/mariadb-dump'
FULL_REBUILD_IMPORT_COMMAND='/usr/local/bin/mariadb'

POSTGRES_RECOVERY_COMMAND='ssh replica1 service postgresql restart'
POSTGRES_ALLOW_FULL_REBUILD='false'
POSTGRES_FULL_REBUILD_TIMEOUT_MINUTES='120'
POSTGRES_FULL_REBUILD_COMMAND=''

TELEGRAM_BOT_TOKEN='123456789:YOUR_BOT_TOKEN'
TELEGRAM_CHAT_ID='123456789'
```

## rc.conf

Enable the service with:

```sh
sysrc mariadb_repmon_enable=YES
```

Supported `rc.conf` variables:

```sh
mariadb_repmon_enable="YES"
mariadb_repmon_user="root"
mariadb_repmon_bin="/usr/local/sbin/mariadb-repmon"
mariadb_repmon_env_file="/usr/local/etc/mariadb-repmon.env"
mariadb_repmon_logfile="/var/log/mariadb-repmon.log"
```

## Service management

```sh
service mariadb_repmon start
service mariadb_repmon status
service mariadb_repmon restart
service mariadb_repmon stop
tail -f /var/log/mariadb-repmon.log
```

## Notes

- The env file contains DB passwords and Telegram credentials. Keep it at `0600`.
- For noisy short network blips, set `UNREACHABLE_ALERT_GRACE_PERIOD_SECONDS` to something like `300` so only sustained outages generate Telegram messages.
- MariaDB forced reposition can hide data loss. Leave `ALLOW_REPOSITION=false` unless that tradeoff is explicitly acceptable.
- MariaDB logical rebuild is destructive. Leave `ALLOW_FULL_REBUILD=false` unless replacing replica data from a fresh master dump is explicitly acceptable.
- PostgreSQL standby rebuild is destructive and broader than MariaDB reposition because PostgreSQL does not expose a MariaDB-style replication error code and reposition flow over SQL. Leave `POSTGRES_ALLOW_FULL_REBUILD=false` unless the standby should really be recreated automatically.
- The PostgreSQL rebuild hook should be treated like an infrastructure command, not a convenience shell one-liner. Test it manually before enabling automatic rebuild.
- The rc.d script uses `daemon -P` so `service mariadb_repmon status` and `stop` track the supervisor process correctly when `-r` restart mode is enabled.
- The rc.d script sources `mariadb_repmon_env_file` during service start and exports those variables before launching the daemon.
