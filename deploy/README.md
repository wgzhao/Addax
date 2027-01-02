# Deployment Templates

Process-manager templates for running `addax-server` as a foreground service on Linux/Unix (RHEL/CentOS/Rocky, Debian/Ubuntu).

`addax-server` intentionally does not provide a `--daemon` flag and writes control-plane logs to `stderr`. Use one of the templates below for background execution, automatic restart, and log management.

| File | Use Case |
| --- | --- |
| `addax-server.service` | **Recommended.** systemd unit for modern Linux distributions. |
| `addax-server.supervisor.conf` | supervisord config for environments without systemd or managed by Supervisor. |

## Prerequisites

Assuming you extracted the release archive to `/opt/addax`:

```bash
# 1. Create a dedicated service user (skip if using an existing user)
sudo useradd --system --home-dir /opt/addax --shell /usr/sbin/nologin addax

# 2. Prepare runtime directories and ownership
sudo mkdir -p /opt/addax/data /opt/addax/log
sudo chown -R addax:addax /opt/addax

# 3. (Optional) Configure environment settings and secrets
sudo cp /opt/addax/conf/server.env.example /opt/addax/conf/server.env
sudo chown addax:addax /opt/addax/conf/server.env
sudo chmod 600 /opt/addax/conf/server.env
```

`addax-server` auto-discovers `conf/server.env` relative to the binary and keeps its entries out of spawned `addax` child processes. Do not move secrets into systemd `EnvironmentFile=` or Supervisor `environment=`.

Adjust `User=`, `WorkingDirectory=`, and `/opt/addax` paths in the templates if you installed Addax elsewhere.

## Option 1: systemd (Recommended)

```bash
sudo cp /opt/addax/deploy/addax-server.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now addax-server
sudo systemctl status addax-server

# Follow logs (default: journald)
journalctl -u addax-server -f
```

To write logs to `/opt/addax/log/addax-server.log` instead of journald, uncomment the `StandardOutput=` and `StandardError=` lines in `addax-server.service` (systemd >= 236) and configure `logrotate` as needed.

## Option 2: supervisord

```bash
# RHEL/CentOS/Rocky:
sudo cp /opt/addax/deploy/addax-server.supervisor.conf /etc/supervisord.d/addax-server.ini

# Debian/Ubuntu:
sudo cp /opt/addax/deploy/addax-server.supervisor.conf /etc/supervisor/conf.d/addax-server.conf

sudo supervisorctl reread
sudo supervisorctl update
sudo supervisorctl status addax-server

# Follow logs
tail -f /opt/addax/log/addax-server.log
```

## Notes

- Go boolean flags require `=`, e.g. `--local-worker=false` (not `--local-worker false`).
- Job execution logs are stored in the database (`execution_logs`) and viewed in the web console; the service log above only contains control-plane events (`[addax-server]`, `[local-worker]`, `[addax-alert]`).
