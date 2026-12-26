package jdbcbridge

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type bridgeAutoStartConfig struct {
	Enabled       bool
	DriversDir    string
	MaxPoolSize   int
	MaxTotalConns int
	IdleExitSec   int
	StartTimeout  time.Duration
	LockDir       string
	// Launcher overrides spawning the JVM process (used in unit tests).
	Launcher func(host string, port int) error
}

func defaultAutoStartConfig(paramEnable *bool, driversDir string) bridgeAutoStartConfig {
	enabled := true
	if env := strings.TrimSpace(os.Getenv("ADDAX_JDBC_BRIDGE_AUTOSTART")); env != "" {
		switch strings.ToLower(env) {
		case "0", "false", "no", "off":
			enabled = false
		}
	}
	if paramEnable != nil {
		enabled = *paramEnable
	}
	return bridgeAutoStartConfig{
		Enabled:       enabled,
		DriversDir:    driversDir,
		MaxPoolSize:   envInt("ADDAX_JDBC_BRIDGE_MAX_POOL_SIZE", 16),
		MaxTotalConns: envInt("ADDAX_JDBC_BRIDGE_MAX_TOTAL_CONNS", 64),
		IdleExitSec:   envInt("ADDAX_JDBC_BRIDGE_IDLE_EXIT_SEC", 600),
		StartTimeout:  15 * time.Second,
	}
}

func envInt(key string, defVal int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return defVal
}

// processStartMu serializes concurrent in-process auto-start attempts.
var processStartMu sync.Mutex

func (c *bridgeClient) healthCheck(ctx context.Context) bool {
	hctx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(hctx, http.MethodGet, c.baseURL+"/health", nil)
	if err != nil {
		return false
	}
	resp, err := c.httpCl.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// ensureRunning checks /health and, if the bridge is local and unreachable,
// coordinates via a cross-process lock file to spawn a single shared daemon.
func (c *bridgeClient) ensureRunning(ctx context.Context) error {
	if c.healthCheck(ctx) {
		return nil
	}
	if !c.autoStart.Enabled {
		return nil
	}
	host, port, ok := parseLocalHTTPEndpoint(c.baseURL)
	if !ok {
		return nil
	}

	timeout := c.autoStart.StartTimeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	deadline := time.Now().Add(timeout)

	processStartMu.Lock()
	defer processStartMu.Unlock()

	if c.healthCheck(ctx) {
		return nil
	}

	lockDir := c.autoStart.LockDir
	if lockDir == "" {
		lockDir = os.TempDir()
	}
	lockPath := filepath.Join(lockDir, fmt.Sprintf("addax-jdbc-bridge-%d.lock", port))

	gotLock, releaseLock := tryAcquireStartLock(lockPath, 30*time.Second)
	if gotLock {
		defer releaseLock()
		// Double-check after acquiring cross-process lock.
		if c.healthCheck(ctx) {
			return nil
		}
		var err error
		if c.autoStart.Launcher != nil {
			err = c.autoStart.Launcher(host, port)
		} else {
			err = c.spawnJavaBridge(host, port)
		}
		if err != nil {
			return fmt.Errorf("auto-start addax-jdbc-bridge: %w", err)
		}
	}

	for time.Now().Before(deadline) {
		if c.healthCheck(ctx) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return fmt.Errorf("addax-jdbc-bridge did not become healthy at %s within %s", c.baseURL, timeout)
}

func parseLocalHTTPEndpoint(raw string) (string, int, bool) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return "", 0, false
	}
	host := u.Hostname()
	if host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return "", 0, false
	}
	portStr := u.Port()
	if portStr == "" {
		return "", 0, false
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return "", 0, false
	}
	return host, port, true
}

func tryAcquireStartLock(lockPath string, staleAfter time.Duration) (bool, func()) {
	tryCreate := func() (*os.File, error) {
		return os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	}
	f, err := tryCreate()
	if err != nil {
		// Clean up stale lock left by a crashed launcher.
		if info, statErr := os.Stat(lockPath); statErr == nil && time.Since(info.ModTime()) > staleAfter {
			_ = os.Remove(lockPath)
			f, err = tryCreate()
		}
	}
	if err != nil {
		return false, func() {}
	}
	_, _ = fmt.Fprintf(f, "%d\n", os.Getpid())
	_ = f.Close()
	return true, func() { _ = os.Remove(lockPath) }
}

func (c *bridgeClient) spawnJavaBridge(host string, port int) error {
	javaBin := strings.TrimSpace(os.Getenv("ADDAX_JAVA_BIN"))
	if javaBin == "" {
		javaBin = "java"
	}
	if _, err := exec.LookPath(javaBin); err != nil {
		return fmt.Errorf("java runtime %q not found in PATH (required to auto-start addax-jdbc-bridge): %w", javaBin, err)
	}

	bridgeDir, mode, target, err := locateBridgeArtifact()
	if err != nil {
		return err
	}

	driversDir := strings.TrimSpace(c.autoStart.DriversDir)
	if driversDir == "" {
		driversDir = strings.TrimSpace(os.Getenv("ADDAX_JDBC_DRIVERS_DIR"))
	}
	if driversDir == "" {
		driversDir = filepath.Join(bridgeDir, "drivers")
	}

	bridgeArgs := []string{
		"--host", host,
		"--port", strconv.Itoa(port),
		"--drivers-dir", driversDir,
		"--max-pool-size", strconv.Itoa(c.autoStart.MaxPoolSize),
		"--max-total-conns", strconv.Itoa(c.autoStart.MaxTotalConns),
		"--idle-exit-sec", strconv.Itoa(c.autoStart.IdleExitSec),
	}

	var args []string
	switch mode {
	case "jar":
		args = append([]string{"-jar", target}, bridgeArgs...)
	case "class":
		args = append([]string{"-cp", bridgeDir, "AddaxJdbcBridge"}, bridgeArgs...)
	case "source":
		args = append([]string{target}, bridgeArgs...)
	default:
		return fmt.Errorf("unknown bridge launch mode %q", mode)
	}

	cmd := exec.Command(javaBin, args...)
	detachProcess(cmd)

	logPath := filepath.Join(os.TempDir(), fmt.Sprintf("addax-jdbc-bridge-%d.log", port))
	if lf, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); err == nil {
		cmd.Stdout = lf
		cmd.Stderr = lf
		defer lf.Close()
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s %v: %w", javaBin, args, err)
	}
	// Release child process handle so the shared daemon outlives this Addax invocation.
	_ = cmd.Process.Release()
	return nil
}

func locateBridgeArtifact() (dir, mode, target string, err error) {
	if explicitJar := strings.TrimSpace(os.Getenv("ADDAX_JDBC_BRIDGE_JAR")); explicitJar != "" {
		if _, err := os.Stat(explicitJar); err == nil {
			return filepath.Dir(explicitJar), "jar", explicitJar, nil
		}
		return "", "", "", fmt.Errorf("ADDAX_JDBC_BRIDGE_JAR %q not found", explicitJar)
	}

	var dirs []string
	if envDir := strings.TrimSpace(os.Getenv("ADDAX_JDBC_BRIDGE_DIR")); envDir != "" {
		dirs = append(dirs, envDir)
	}
	if exe, err := os.Executable(); err == nil {
		exeDir := filepath.Dir(exe)
		dirs = append(dirs,
			filepath.Join(exeDir, "..", "bridge", "jdbc-bridge"),
			filepath.Join(exeDir, "bridge", "jdbc-bridge"),
		)
	}
	if cwd, err := os.Getwd(); err == nil {
		dirs = append(dirs, filepath.Join(cwd, "bridge", "jdbc-bridge"))
	}

	for _, d := range dirs {
		if jar := filepath.Join(d, "addax-jdbc-bridge.jar"); fileExists(jar) {
			return d, "jar", jar, nil
		}
		if cls := filepath.Join(d, "AddaxJdbcBridge.class"); fileExists(cls) {
			return d, "class", cls, nil
		}
		if src := filepath.Join(d, "AddaxJdbcBridge.java"); fileExists(src) {
			return d, "source", src, nil
		}
	}
	return "", "", "", fmt.Errorf("cannot locate AddaxJdbcBridge (.jar/.class/.java); set ADDAX_JDBC_BRIDGE_DIR or start addax-jdbc-bridge manually")
}

func fileExists(p string) bool {
	info, err := os.Stat(p)
	return err == nil && !info.IsDir()
}
