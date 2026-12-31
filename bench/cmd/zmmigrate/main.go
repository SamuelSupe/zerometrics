// zmmigrate copies bounded, checksummed raw sample windows through the
// Prometheus Remote Read and Write protocols. See docs/migration.md.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/prometheus/prompb"
)

type matches []string

func (m *matches) String() string     { return strings.Join(*m, ",") }
func (m *matches) Set(s string) error { *m = append(*m, s); return nil }

type peer struct {
	URL    string `json:"url"`
	Tenant string `json:"tenant"`
}
type plan struct {
	Source peer    `json:"source"`
	Match  matches `json:"match"`
	Start  int64   `json:"start_ms"`
	End    int64   `json:"end_ms"`
	Window int64   `json:"window_ms"`
}
type job struct {
	remote                                                    peer
	client                                                    *http.Client
	token, dir, pin                                           string
	retries, maxBytes, batchBytes, batchPoints, samplesPerSec int
}

func (j *job) path(name string) string { return filepath.Join(j.dir, name) }

var matcher = regexp.MustCompile(`^([^=!~]+)(=~|!~|!=|=)(.*)$`)

func (p plan) filters() ([]*prompb.LabelMatcher, error) {
	var filters []*prompb.LabelMatcher
	types := map[string]prompb.LabelMatcher_Type{"=": prompb.LabelMatcher_EQ, "!=": prompb.LabelMatcher_NEQ, "=~": prompb.LabelMatcher_RE, "!~": prompb.LabelMatcher_NRE}
	for _, s := range p.Match {
		fields := matcher.FindStringSubmatch(s)
		if len(fields) != 4 || strings.TrimSpace(fields[1]) != fields[1] {
			return nil, fmt.Errorf("invalid -match %q", s)
		}
		if strings.HasSuffix(fields[2], "~") {
			if _, err := regexp.Compile(fields[3]); err != nil {
				return nil, err
			}
		}
		filters = append(filters, &prompb.LabelMatcher{Type: types[fields[2]], Name: fields[1], Value: fields[3]})
	}
	return filters, nil
}
func run(args []string) error {
	if len(args) < 1 || (args[0] != "export" && args[0] != "import" && args[0] != "verify") {
		return errors.New("usage: zmmigrate export|verify|import -dir DIRECTORY [options]")
	}
	mode := args[0]
	var p plan
	var j job
	flags := flag.NewFlagSet("zmmigrate "+mode, flag.ContinueOnError)
	flags.StringVar(&j.dir, "dir", "", "archive directory (resumable)")
	flags.StringVar(&j.remote.URL, "url", "", "full Remote Read or Remote Write URL")
	flags.StringVar(&j.remote.Tenant, "tenant", "", "X-Scope-OrgID (required for ZeroMetrics)")
	flags.StringVar(&j.token, "token-file", "", "file containing just the bearer token; reread per request")
	flags.StringVar(&j.pin, "digest", "", "expected manifest SHA-256 (required on import and verify)")
	flags.IntVar(&j.retries, "retries", 3, "retries per transient error")
	flags.IntVar(&j.batchPoints, "batch-samples", 10000, "maximum samples per write")
	flags.IntVar(&j.batchBytes, "batch-bytes", 4<<20, "maximum uncompressed write bytes")
	flags.IntVar(&j.samplesPerSec, "samples-per-second", 0, "import throttle, 0 disables")
	timeout := flags.Duration("timeout", 90*time.Second, "timeout per request")
	maxMiB := flags.Int("max-part-mib", 32, "maximum uncompressed part; split larger export windows")
	flags.Var(&p.Match, "match", "label=value, label!=value, label=~regex, label!~regex; repeatable, AND")
	flags.Int64Var(&p.Start, "start-ms", math.MinInt64, "inclusive start time in Unix milliseconds")
	flags.Int64Var(&p.End, "end-ms", math.MinInt64, "inclusive end time in Unix milliseconds")
	window := flags.Duration("window", time.Hour, "initial export window")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 || j.dir == "" || *timeout <= 0 || *maxMiB < 1 || *maxMiB > 256 || j.batchPoints < 1 || j.batchPoints > 1000000 || j.batchBytes < 1 || j.batchBytes > 256<<20 || j.samplesPerSec < 0 || j.retries < 0 || j.retries > 12 {
		return errors.New("invalid arguments or limits; use -h for help")
	}
	j.maxBytes = *maxMiB << 20
	if mode != "verify" {
		u, err := url.Parse(j.remote.URL)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("specify a full HTTP(S) -url without inline credentials, query or fragment")
		}
	}
	j.client = &http.Client{Timeout: *timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if mode == "export" {
		p.Source = j.remote
		p.Window = window.Milliseconds()
		if p.Start == math.MinInt64 || p.End < p.Start || p.End == math.MaxInt64 || p.Window < 1 || p.End-p.Start < 0 {
			return errors.New("invalid or missing -start-ms, -end-ms or -window")
		}
		if len(p.Match) == 0 {
			p.Match = matches{"__name__=~.+"}
		}
		if err := os.MkdirAll(j.dir, 0700); err != nil {
			return err
		}
	} else if len(j.pin) != 64 {
		return errors.New("pin the exported manifest with -digest")
	}
	dir, err := os.Open(j.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err = syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("lock archive: %w", err)
	}
	if mode == "export" {
		return j.export(p)
	}
	return j.consume(mode == "import")
}

func report(info any) error { return json.NewEncoder(os.Stdout).Encode(info) }
func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "zmmigrate:", err)
		os.Exit(1)
	}
}
