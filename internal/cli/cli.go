// Package cli parses hector's command line.
package cli

import (
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"hector/internal/config"
	"hector/internal/datagen"
	"hector/internal/s3"
	"hector/internal/units"
)

// ErrHelp and ErrVersion end parsing without being failures.
var (
	ErrHelp    = errors.New("help requested")
	ErrVersion = errors.New("version requested")
)

// Credentials are kept apart from Config on purpose: Config is written into
// the results file, and secrets must never land there.
type Credentials struct {
	AccessKey, SecretKey, Session string
}

// FromEnv reads the usual AWS environment variables. Command-line flags
// override these, and there is no credential file or metadata lookup: a
// profiler should use the keys it was told to use, not go hunting.
func FromEnv() Credentials {
	return Credentials{
		AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		Session:   os.Getenv("AWS_SESSION_TOKEN"),
	}
}

type parser struct {
	args  []string
	i     int
	c     *config.Config
	creds Credentials
	// The grid axes start with a default value. The first use of a flag
	// replaces that default; later uses add to it, so --size 1m --size 8m
	// sweeps both rather than sweeping the default as well.
	opsSet, sizeSet, partSet, concSet, classSet bool
}

// firstUse clears a default the first time its flag is given.
func firstUse[T any](set *bool, dst *[]T) {
	if !*set {
		*set = true
		*dst = nil
	}
}

// Parse builds a finished configuration from arguments, excluding argv[0]
// and any subcommand.
func Parse(args []string) (*config.Config, Credentials, error) {
	p := &parser{args: args, c: config.Defaults(), creds: FromEnv()}
	p.c.CommandLine = "hector " + strings.Join(redact(args), " ")
	if err := p.run(); err != nil {
		return nil, p.creds, err
	}
	if err := p.c.Finalize(); err != nil {
		return nil, p.creds, err
	}
	if !p.c.SeedSet {
		var b [8]byte
		crand.Read(b[:])
		p.c.Seed = binary.LittleEndian.Uint64(b[:])
	}
	return p.c, p.creds, nil
}

// redact keeps secrets out of the command line recorded in the results.
func redact(args []string) []string {
	out := append([]string(nil), args...)
	for i := 0; i < len(out); i++ {
		name, _, inline := strings.Cut(out[i], "=")
		if name != "--secret-key" && name != "--access-key" && name != "--session-token" {
			continue
		}
		if inline {
			out[i] = name + "=***"
		} else if i+1 < len(out) {
			out[i+1] = "***"
			i++
		}
	}
	return out
}

func (p *parser) next(flag string) (string, error) {
	if p.i+1 >= len(p.args) {
		return "", fmt.Errorf("%s needs a value", flag)
	}
	p.i++
	return p.args[p.i], nil
}

func (p *parser) run() error {
	for p.i = 0; p.i < len(p.args); p.i++ {
		a := p.args[p.i]
		if a == "" {
			continue
		}
		if !strings.HasPrefix(a, "-") {
			return fmt.Errorf("unexpected argument %q", a)
		}
		name, inline, hasInline := strings.Cut(strings.TrimLeft(a, "-"), "=")
		val := func() (string, error) {
			if hasInline {
				return inline, nil
			}
			return p.next("--" + name)
		}
		boolVal := func() (bool, error) {
			if !hasInline {
				return true, nil
			}
			return strconv.ParseBool(inline)
		}
		if err := p.one(name, val, boolVal); err != nil {
			return err
		}
	}
	return nil
}

func (p *parser) one(name string, val func() (string, error), boolVal func() (bool, error)) error {
	c := p.c
	var err error
	var v string
	switch name {
	case "h", "help":
		return ErrHelp
	case "v", "version":
		return ErrVersion

	// Endpoint.
	case "e", "endpoint":
		c.Endpoint, err = val()
	case "b", "bucket":
		c.Bucket, err = val()
	case "prefix":
		c.Prefix, err = val()
	case "region":
		c.Region, err = val()
	case "path-style":
		c.PathStyle, err = boolVal()
	case "access-key":
		p.creds.AccessKey, err = val()
	case "secret-key":
		p.creds.SecretKey, err = val()
	case "session-token":
		p.creds.Session, err = val()
	case "client":
		if v, err = val(); err == nil {
			c.Client = strings.ToLower(v)
		}

	// The grid.
	case "op", "ops":
		if v, err = val(); err == nil {
			err = p.addOps(v)
		}
	case "s", "size":
		if v, err = val(); err == nil {
			firstUse(&p.sizeSet, &c.ObjectSizes)
			err = appendSizes(&c.ObjectSizes, v)
		}
	case "part", "part-size":
		if v, err = val(); err == nil {
			firstUse(&p.partSet, &c.PartSizes)
			err = appendSizes(&c.PartSizes, v)
		}
	case "c", "concurrency":
		if v, err = val(); err == nil {
			firstUse(&p.concSet, &c.Concurrency)
			err = appendInts(&c.Concurrency, v)
		}
	case "storage-class", "class", "tier":
		if v, err = val(); err == nil {
			firstUse(&p.classSet, &c.StorageClasses)
			err = appendStrings(&c.StorageClasses, v)
		}
	case "part-parallel":
		if v, err = val(); err == nil {
			c.PartParallel, err = strconv.Atoi(v)
		}

	// How much work.
	case "n", "objects":
		if v, err = val(); err == nil {
			c.Objects, err = strconv.Atoi(v)
		}
	case "d", "duration":
		if v, err = val(); err == nil {
			c.Duration, err = time.ParseDuration(v)
		}
	case "warmup":
		if v, err = val(); err == nil {
			c.Warmup, err = strconv.Atoi(v)
		}
	case "range":
		if v, err = val(); err == nil {
			c.RangeLen, err = units.ParseSize(v, units.MiB)
		}
	case "list-keys":
		if v, err = val(); err == nil {
			c.ListKeys, err = strconv.Atoi(v)
		}

	// Client behaviour.
	case "max-idle-conns":
		if v, err = val(); err == nil {
			c.MaxIdleConnsPerHost, err = strconv.Atoi(v)
		}
	case "no-keep-alive":
		c.DisableKeepAlives, err = boolVal()
	case "insecure":
		c.InsecureTLS, err = boolVal()
	case "http2":
		c.ForceHTTP2, err = boolVal()
	case "retries":
		if v, err = val(); err == nil {
			var n int
			if n, err = strconv.Atoi(v); err == nil {
				c.MaxAttempts = n + 1
			}
		}
	case "sign-payload":
		c.SignPayload, err = boolVal()
	case "dial-timeout":
		if v, err = val(); err == nil {
			c.DialTimeout, err = time.ParseDuration(v)
		}
	case "response-timeout":
		if v, err = val(); err == nil {
			c.ResponseTimeout, err = time.ParseDuration(v)
		}

	// Data.
	case "pattern":
		if v, err = val(); err == nil {
			c.Pattern, err = datagen.ParseSpec(v)
		}
	case "seed":
		if v, err = val(); err == nil {
			c.Seed, err = strconv.ParseUint(v, 0, 64)
			c.SeedSet = true
		}
	case "verify":
		c.Verify, err = boolVal()

	// Housekeeping and output.
	case "keep":
		c.Keep, err = boolVal()
	case "rest":
		if v, err = val(); err == nil {
			c.Rest, err = time.ParseDuration(v)
		}
	case "min-duration":
		if v, err = val(); err == nil {
			c.MinReliable, err = time.ParseDuration(v)
		}
	case "histograms":
		c.Histograms, err = boolVal()
	case "json":
		c.JSONPath, err = val()
	case "html":
		c.HTMLPath, err = val()
	case "csv":
		c.CSVPath, err = val()
	case "out":
		if v, err = val(); err == nil {
			v = strings.TrimSuffix(v, ".json")
			c.JSONPath, c.HTMLPath = v+".json", v+".html"
		}
	case "label":
		c.Label, err = val()
	case "quiet", "q":
		c.Quiet, err = boolVal()

	// Cluster.
	case "cluster":
		c.ClusterFile, err = val()
	case "cluster-port":
		if v, err = val(); err == nil {
			c.ClusterPort, err = strconv.Atoi(v)
		}
	case "cluster-host":
		// Repeatable: each use adds a node, so a small cluster needs no
		// file. --cluster-advertise is the other direction, and separate.
		var h string
		h, err = val()
		if err == nil {
			c.ClusterHosts = append(c.ClusterHosts, h)
		}
	case "cluster-advertise":
		c.ClusterHost, err = val()
	case "cluster-bind":
		c.ClusterBind, err = val()
	case "cluster-no-launch":
		c.ClusterNoLaunch, err = boolVal()
	case "cluster-timeout":
		if v, err = val(); err == nil {
			c.ClusterTimeout, err = time.ParseDuration(v)
		}
	case "launcher":
		c.Launcher, err = val()

	default:
		return fmt.Errorf("unknown option --%s (try --help)", name)
	}
	if err != nil {
		return fmt.Errorf("--%s: %w", name, err)
	}
	return nil
}

// addOps accepts a comma list, a repeated flag, or "all".
func (p *parser) addOps(v string) error {
	firstUse(&p.opsSet, &p.c.Ops)
	for _, name := range strings.Split(v, ",") {
		name = strings.ToLower(strings.TrimSpace(name))
		if name == "" {
			continue
		}
		if name == "all" {
			p.c.Ops = append(p.c.Ops, s3.AllOps...)
			continue
		}
		if name == "multipart-put" || name == "mpu" {
			name = s3.OpMultipart
		}
		p.c.Ops = append(p.c.Ops, name)
	}
	return nil
}

// appendSizes accepts "8m" or "1m,8m,64m". The first use replaces the
// default, later uses add to it, so --size 1m --size 8m sweeps both.
func appendSizes(dst *[]int64, v string) error {
	var got []int64
	for _, part := range strings.Split(v, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := units.ParseSize(part, units.MiB)
		if err != nil {
			return err
		}
		got = append(got, n)
	}
	if len(got) == 0 {
		return fmt.Errorf("no size given")
	}
	*dst = append(*dst, got...)
	return nil
}

// appendStrings takes a comma-separated list, or one value per use of the
// flag, the way every other grid flag here does.
func appendStrings(dst *[]string, v string) error {
	var got []string
	for _, part := range strings.Split(v, ",") {
		if part = strings.TrimSpace(part); part != "" {
			got = append(got, part)
		}
	}
	if len(got) == 0 {
		return fmt.Errorf("no value given")
	}
	*dst = append(*dst, got...)
	return nil
}

func appendInts(dst *[]int, v string) error {
	var got []int
	for _, part := range strings.Split(v, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.Atoi(part)
		if err != nil {
			return fmt.Errorf("%q is not a number", part)
		}
		got = append(got, n)
	}
	*dst = append(*dst, got...)
	return nil
}
