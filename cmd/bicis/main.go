package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/AbrahamCete/bicis-cli/internal/bicis"
	"github.com/AbrahamCete/bicis-cli/internal/cli"
	"github.com/AbrahamCete/bicis-cli/internal/mcp"
)

var version = ""

func resolveVersion() string {
	if v := strings.TrimSpace(version); v != "" {
		return v
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		if v := strings.TrimSpace(bi.Main.Version); v != "" && v != "(devel)" {
			return v
		}
		var rev, ts string
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				rev = s.Value
			case "vcs.time":
				ts = s.Value
			}
		}
		if len(rev) >= 12 {
			if parsed, err := time.Parse(time.RFC3339, ts); err == nil {
				return fmt.Sprintf("v0.0.0-%s-%s", parsed.UTC().Format("20060102150405"), rev[:12])
			}
			return rev[:12]
		}
	}
	return "dev"
}

func main() {
	ignoreSIGPIPE()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		select {
		case <-sigCh:
			// Restore default OS signal disposition immediately so a repeated signal terminates promptly.
			signal.Stop(sigCh)
			cancel()
		case <-ctx.Done():
			signal.Stop(sigCh)
		}
	}()

	var opts []bicis.ClientOption
	if rawEnvURL, ok := os.LookupEnv("BICIS_BASE_URL"); ok {
		validated, err := bicis.ValidateLoopbackBaseURL(rawEnvURL)
		if err != nil {
			os.Exit(cli.WriteError(os.Stderr, cli.EffectiveHumanFlag(os.Args[1:]), err))
		}
		opts = append(opts, bicis.WithBaseURL(validated))
	}

	ver := resolveVersion()
	app := &cli.App{
		Version: ver,
		Client:  bicis.NewClient(opts...),
		Stdin:   os.Stdin,
		Stdout:  os.Stdout,
		Stderr:  os.Stderr,
		RunMCP: func(ctx context.Context, c *bicis.Client, in io.Reader, out io.Writer) error {
			return mcp.ServeStdio(ctx, c, ver, in, out)
		},
	}
	os.Exit(app.Run(ctx, os.Args[1:]))
}
