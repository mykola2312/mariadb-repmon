# MariaDB Replication Monitor for FreeBSD

This repo provides a small Go daemon that runs on the MariaDB master, watches `SHOW SLAVE STATUS` on the replica, attempts conservative recovery, and sends Telegram alerts without spamming.

It is designed for classic MariaDB file/position replication on FreeBSD and is intended to run under `rc.d` via `/usr/sbin/daemon`.

## Behavior

- Healthy means `Slave_IO_Running=Yes` and `Slave_SQL_Running=Yes`.
- On breakage, the monitor logs a detailed replication summary and sends one Telegram alert for the incident.
- It first tries `STOP SLAVE; START SLAVE;`.
- Forced reposition is only attempted when `ALLOW_REPOSITION=true` and the slave is in an impossible-position IO failure such as `Last_IO_Errno=1236`.
- Automatic logical replica rebuild is only attempted when `ALLOW_FULL_REBUILD=true`, and only for one of these incident classes:
- impossible-position IO failures such as `Last_IO_Errno=1236`
- SQL divergence errors indicating missing rows, such as `Last_SQL_Errno=1032`, `HA_ERR_KEY_NOT_FOUND`, or `Can't find record`
- SQL divergence errors indicating duplicate rows, such as `Last_SQL_Errno=1062`, `HA_ERR_FOUND_DUPP_KEY`, or `Duplicate entry`
- The rebuild path uses a fresh logical dump from the master with replication coordinates captured from the dump header, then imports that dump into the replica and runs `CHANGE MASTER TO MASTER_LOG_FILE=..., MASTER_LOG_POS=...`.
- Automatic rebuild always excludes `mysql`, `information_schema`, `performance_schema`, and `sys`.
- SQL thread problems are reported, but the monitor never runs `SQL_SLAVE_SKIP_COUNTER`.
- Temporary DB or network failures are logged and retried forever. The process does not exit on those runtime failures.

## Configuration

Required environment variables:

```sh
MASTER_DSN='root:MASTER_PASSWORD@tcp(127.0.0.1:3306)/?timeout=5s&readTimeout=5s&writeTimeout=5s'
SLAVE_DSN='root:SLAVE_PASSWORD@tcp(10.128.0.7:3306)/?timeout=5s&readTimeout=5s&writeTimeout=5s'
```

Optional environment variables:

```sh
POLL_INTERVAL_SECONDS='10'
UNREACHABLE_ALERT_GRACE_PERIOD_SECONDS='0'
ALLOW_REPOSITION='false'
ALLOW_FULL_REBUILD='false'
FULL_REBUILD_TIMEOUT_MINUTES='120'
FULL_REBUILD_DUMP_COMMAND=''
FULL_REBUILD_IMPORT_COMMAND=''
TELEGRAM_BOT_TOKEN=''
TELEGRAM_CHAT_ID=''
```

If `TELEGRAM_BOT_TOKEN` or `TELEGRAM_CHAT_ID` is missing, the daemon still runs and only logs locally.

`UNREACHABLE_ALERT_GRACE_PERIOD_SECONDS` delays the Telegram "cannot read slave status" alert until the slave has been unreachable for that long continuously. If the slave recovers before the grace period expires, no unreachable/reachable-again Telegram pair is sent. `0` keeps the original immediate-alert behavior.

For automatic logical rebuild, the monitor looks for these client pairs on the master host:

- `/usr/local/bin/mariadb-dump` with `/usr/local/bin/mariadb`
- `/usr/local/bin/mysqldump` with `/usr/local/bin/mysql`

Set `FULL_REBUILD_DUMP_COMMAND` and `FULL_REBUILD_IMPORT_COMMAND` explicitly if those binaries live somewhere else.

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

Example `/usr/local/etc/mariadb-repmon.env`:

```sh
MASTER_DSN='root:MASTER_PASSWORD@tcp(127.0.0.1:3306)/?timeout=5s&readTimeout=5s&writeTimeout=5s'
SLAVE_DSN='root:SLAVE_PASSWORD@tcp(10.128.0.7:3306)/?timeout=5s&readTimeout=5s&writeTimeout=5s'

POLL_INTERVAL_SECONDS='10'
UNREACHABLE_ALERT_GRACE_PERIOD_SECONDS='300'
ALLOW_REPOSITION='false'
ALLOW_FULL_REBUILD='false'
FULL_REBUILD_TIMEOUT_MINUTES='120'
FULL_REBUILD_DUMP_COMMAND='/usr/local/bin/mariadb-dump'
FULL_REBUILD_IMPORT_COMMAND='/usr/local/bin/mariadb'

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
- For noisy short slave-network blips, set `UNREACHABLE_ALERT_GRACE_PERIOD_SECONDS` to something like `300` so only sustained outages generate Telegram messages.
- Forced reposition can hide data loss. Leave `ALLOW_REPOSITION=false` unless that tradeoff is explicitly acceptable.
- Automatic logical rebuild is even more destructive than reposition. Leave `ALLOW_FULL_REBUILD=false` unless replacing replica data from a fresh master dump is explicitly acceptable.
- The logical rebuild path always excludes `mysql`, `information_schema`, `performance_schema`, and `sys` so the monitor does not overwrite replica-local accounts and server metadata.
- SQL `1032` / `HA_ERR_KEY_NOT_FOUND` and `1062` / `HA_ERR_FOUND_DUPP_KEY` are treated as divergence signals for rebuild only when `ALLOW_FULL_REBUILD=true`. The monitor still never auto-runs `SQL_SLAVE_SKIP_COUNTER`.
- `mariadb-dump --single-transaction` is most appropriate for transactional workloads. If the replicated data depends heavily on non-transactional tables, a logical rebuild may not be perfectly point-in-time consistent.
- The monitor intentionally uses classic MariaDB `SLAVE` commands for compatibility with older deployments.
- The rc.d script uses `daemon -P` so `service mariadb_repmon status` and `stop` track the supervisor process correctly when `-r` restart mode is enabled.
- The rc.d script sources `mariadb_repmon_env_file` during service start and exports those variables before launching the daemon.
