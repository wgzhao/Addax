package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/engine"
	"github.com/wgzhao/addax/internal/exitcode"
	"github.com/wgzhao/addax/internal/spi"

	// Register all built-in plugins via shared registration package.
	_ "github.com/wgzhao/addax/internal/plugins/builtin"
)

// Build metadata injected via -ldflags.
var (
	version   = "next-dev"
	commit    = "unknown"
	buildDate = "unknown"
)

type stringSliceFlag []string

func (s *stringSliceFlag) String() string { return strings.Join(*s, ",") }
func (s *stringSliceFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func main() {
	os.Exit(runCLI(os.Args[1:], os.Stdout, os.Stderr))
}

func runCLI(rawArgs []string, stdout, stderr io.Writer) int {
	if len(rawArgs) > 0 {
		switch rawArgs[0] {
		case "inspect":
			return runInspectCLI(rawArgs[1:], stdout, stderr)
		case "worker":
			return runWorkerCLI(rawArgs[1:], stdout, stderr)
		}
	}

	fs := flag.NewFlagSet("addax", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		showVersion    = fs.Bool("version", false, "print version information and exit")
		showVersionSh  = fs.Bool("v", false, "shorthand for --version")
		listPlugins    = fs.Bool("list-plugins", false, "list all built-in reader and writer plugins and exit")
		checkOnly      = fs.Bool("check", false, "validate job configuration and plugin initialization without running")
		dryRun         = fs.Bool("dry-run", false, "plan splits and display schema without writing data")
		encryptText    = fs.String("encrypt", "", "encrypt a plaintext secret as ${enc:...} and exit")
		coreConfigPath = fs.String("core-config", "", "path to conf/core.json (auto-discovered if omitted)")
		jobID          = fs.String("job-id", "", "deterministic job id for checkpoint/resume")
		stateDir       = fs.String("state-dir", "", "directory to persist split-level checkpoint state")
		resume         = fs.Bool("resume", false, "resume from existing checkpoint state for --job-id")
		batchSize      = fs.Int("batch-size", 4096, "rows per columnar batch")
		maxMemMB       = fs.Int("max-memory", 0, "bounded batch pool memory cap in MB (overrides conf/core.json)")
		parallelismOvr = fs.Int("parallelism", 0, "override job parallelism if > 0")
		speedByteOvr   = fs.Int64("speed-byte", 0, "override byte/s rate limit if > 0")
		speedRecOvr    = fs.Int64("speed-record", 0, "override record/s rate limit if > 0")
		reportInterval = fs.Int("report-interval", 0, "progress report interval in ms (-1 disables, 0 uses config)")
		logDir         = fs.String("log-dir", "", "directory for job log files (default: <addax_home>/log or ./log; 'none' disables)")
		noLogFile      = fs.Bool("no-log-file", false, "disable writing job logs to a file")
		logLevelStr    string
		params         stringSliceFlag
		defines        stringSliceFlag
	)
	fs.StringVar(&logLevelStr, "log-level", "", "log level: debug, info, warn, error, off (default: info)")
	fs.StringVar(&logLevelStr, "L", "", "shorthand for --log-level")
	fs.Var(&params, "p", `job parameters, e.g. -p "-Ddt=20260101 -Denv=prod" or -p k=v (repeatable)`)
	fs.Var(&params, "params", "alias for -p")
	fs.Var(&defines, "D", "define a job variable as key=value (repeatable)")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: addax [flags] <job.(json|jsonc|yaml|yml)>\n       addax inspect <test-conn|schemas|tables|describe|plugin-schema> [flags]\n       addax worker --server <url> [flags]\n\nFlags:\n")
		fs.PrintDefaults()
	}

	normalized, positional := normalizeCLIArgs(rawArgs, fs)
	if err := fs.Parse(normalized); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	positional = append(positional, fs.Args()...)

	if *showVersion || *showVersionSh {
		fmt.Fprintf(stdout, "Addax %s (commit=%s, built=%s, go=%s, %s/%s)\n",
			version, commit, buildDate, runtime.Version(), runtime.GOOS, runtime.GOARCH)
		return 0
	}

	if *listPlugins {
		readers := spi.ListReaders()
		writers := spi.ListWriters()
		fmt.Fprintf(stdout, "Readers (%d):\n", len(readers))
		for _, r := range readers {
			fmt.Fprintf(stdout, "  %s\n", r)
		}
		fmt.Fprintf(stdout, "Writers (%d):\n", len(writers))
		for _, w := range writers {
			fmt.Fprintf(stdout, "  %s\n", w)
		}
		return 0
	}

	if *encryptText != "" {
		enc, err := config.EncryptPassword(*encryptText)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return exitcode.SecretError
		}
		fmt.Fprintf(stdout, "${enc:%s}\n", enc)
		return exitcode.OK
	}

	if len(positional) < 1 {
		fs.Usage()
		return 2
	}

	vars, err := mergeCLIVars(params, defines)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	loadOpts := config.LoadOptions{
		Vars:                vars,
		CoreConfigPath:      *coreConfigPath,
		ParallelismOverride: *parallelismOvr,
		SpeedByteOverride:   *speedByteOvr,
		SpeedRecordOverride: *speedRecOvr,
		MaxMemoryMBOverride: *maxMemMB,
	}
	if isFlagPassed(fs, "report-interval") {
		v := *reportInterval
		loadOpts.ReportIntervalOverride = &v
	}

	jobPath := positional[0]
	cfg, err := config.LoadFileWithOptions(jobPath, loadOpts)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return exitcode.Classify(err, exitcode.ConfigError)
	}

	if *checkOnly {
		if err := engine.Check(cfg, *jobID); err != nil {
			fmt.Fprintf(stderr, "CHECK FAILED: %v\n", err)
			return exitcode.CodeOf(err)
		}
		content := cfg.Job.Content[0]
		fmt.Fprintf(stdout, "CHECK OK: reader=%s writer=%s parallelism=%d maxMemoryMB=%d reportIntervalMs=%d\n",
			content.Reader.Name, content.Writer.Name,
			cfg.Job.Setting.Parallelism, cfg.MaxMemoryMB, cfg.ReportInterval)
		return exitcode.OK
	}

	if *dryRun {
		res, err := engine.DryRun(cfg, *jobID)
		if err != nil {
			fmt.Fprintf(stderr, "DRY-RUN FAILED: %v\n", err)
			return exitcode.CodeOf(err)
		}
		printDryRun(stdout, res)
		return exitcode.OK
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	var caughtSigCode atomic.Int32
	sigDone := make(chan struct{})
	go func() {
		select {
		case s := <-sigCh:
			caughtSigCode.Store(int32(exitcode.SignalExitCode(s)))
			cancel()
		case <-sigDone:
		}
	}()
	defer close(sigDone)

	var reportDur time.Duration
	if cfg.ReportInterval < 0 {
		reportDur = -1
	} else if cfg.ReportInterval > 0 {
		reportDur = time.Duration(cfg.ReportInterval) * time.Millisecond
	}

	if strings.TrimSpace(logLevelStr) == "" {
		logLevelStr = strings.TrimSpace(vars["loglevel"])
	}
	if strings.TrimSpace(logLevelStr) == "" {
		logLevelStr = os.Getenv("ADDAX_LOG_LEVEL")
	}
	logLevel, err := engine.ParseLogLevel(logLevelStr)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 2
	}

	logOut := stderr
	effectiveLogDir := strings.TrimSpace(*logDir)
	if effectiveLogDir == "" {
		effectiveLogDir = strings.TrimSpace(vars["addax.log"])
	}
	explicitLogDir := effectiveLogDir != ""
	explicitLogFile := strings.TrimSpace(vars["log.file.name"])
	logFile, logPath, logErr := openJobLogFile(effectiveLogDir, explicitLogFile, jobPath, *noLogFile)
	if logErr != nil {
		if explicitLogDir {
			fmt.Fprintf(stderr, "ERROR: %v\n", logErr)
			return exitcode.SystemResource
		}
		if logLevel <= engine.LevelWarn {
			fmt.Fprintf(stderr, "%s WARN  log        - %v (continuing with console output only)\n",
				time.Now().Format("2006-01-02 15:04:05.000"), logErr)
		}
	}
	if logFile != nil {
		defer logFile.Close()
		logOut = io.MultiWriter(stderr, logFile)
	}

	effectiveBatchSize := *batchSize
	if !isFlagPassed(fs, "batch-size") && cfg.Job.Setting.BatchSize > 0 {
		effectiveBatchSize = cfg.Job.Setting.BatchSize
	}

	_, err = engine.Run(ctx, cfg, engine.Options{
		JobID:            *jobID,
		JobName:          vars["jobName"],
		Version:          version,
		StateDir:         *stateDir,
		EnableCheckpoint: *stateDir != "" && *jobID != "",
		Resume:           *resume,
		BatchSize:        effectiveBatchSize,
		MaxMemoryMB:      cfg.MaxMemoryMB,
		ReportInterval:   reportDur,
		LogWriter:        logOut,
		LogFilePath:      logPath,
		LogLevel:         logLevel,
	})
	if err != nil {
		fmt.Fprintf(logOut, "JOB FAILED: %v\n", err)
		if sigCode := int(caughtSigCode.Load()); sigCode != 0 {
			return sigCode
		}
		return exitcode.CodeOf(err)
	}

	return exitcode.OK
}

func mergeCLIVars(params, defines []string) (map[string]string, error) {
	pVars, err := config.ParseParamFlags(params)
	if err != nil {
		return nil, err
	}
	dVars, err := config.ParseDefineFlags(defines)
	if err != nil {
		return nil, err
	}
	for k, v := range dVars {
		pVars[k] = v
	}
	return pVars, nil
}

func isFlagPassed(fs *flag.FlagSet, name string) bool {
	found := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

// normalizeCLIArgs expands attached Java-style flags (-p"-Dk=v", -Dk=v) and
// separates flags from positional arguments so flags can appear before or after
// the job file path.
func normalizeCLIArgs(args []string, fs *flag.FlagSet) ([]string, []string) {
	boolFlags := map[string]bool{}
	fs.VisitAll(func(f *flag.Flag) {
		if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
			boolFlags[f.Name] = true
		}
	})

	var flagsOut []string
	var posOut []string

	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			posOut = append(posOut, args[i+1:]...)
			break
		}
		// Attached -p<val> (Java addax.sh style: -p"-Dk1=v1 -Dk2=v2").
		if strings.HasPrefix(a, "-p") && len(a) > 2 && a[2] != '=' && !strings.HasPrefix(a, "-params") {
			flagsOut = append(flagsOut, "-p", a[2:])
			continue
		}
		// Attached -D<k=v>.
		if strings.HasPrefix(a, "-D") && len(a) > 2 && a[2] != '=' {
			flagsOut = append(flagsOut, "-D", a[2:])
			continue
		}
		if strings.HasPrefix(a, "-") && a != "-" {
			name := strings.TrimLeft(a, "-")
			if eq := strings.IndexByte(name, '='); eq >= 0 {
				flagsOut = append(flagsOut, a)
				continue
			}
			flagsOut = append(flagsOut, a)
			if !boolFlags[name] && name != "h" && name != "help" && i+1 < len(args) {
				i++
				flagsOut = append(flagsOut, args[i])
			}
			continue
		}
		posOut = append(posOut, a)
	}
	return flagsOut, posOut
}

func printDryRun(w io.Writer, res *engine.DryRunResult) {
	fmt.Fprintf(w, "DRY-RUN OK: reader=%s writer=%s parallelism=%d splits=%d\n",
		res.ReaderName, res.WriterName, res.Channel, len(res.Splits))
	if res.Schema != nil && len(res.Schema.Fields) > 0 {
		fmt.Fprintf(w, "Schema (%d columns):\n", len(res.Schema.Fields))
		for i, f := range res.Schema.Fields {
			fmt.Fprintf(w, "  [%d] %s (%s)\n", i, f.Name, f.Type.String())
		}
	}
	fmt.Fprintf(w, "Splits (%d):\n", len(res.Splits))
	for i, sp := range res.Splits {
		fmt.Fprintf(w, "  [%d] id=%s\n", i, sp.ID)
	}
}
