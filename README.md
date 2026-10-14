# hector

Profiles an S3 endpoint: what each request costs, **where the time goes**, and
what that says about the endpoint and about the client in front of it.

Most S3 benchmarks report a throughput number. That number is often measuring
TLS handshakes, or a client-side CPU limit, or an endpoint politely asking you
to slow down — and it cannot tell you which. hector breaks every request into
DNS, connect, TLS, sending, **time to first byte**, and reading the body, then
draws the result as a surface across object size, part size and concurrency.

```sh
hector --endpoint https://s3.us-east-1.amazonaws.com --bucket my-bucket --out aws
hector --endpoint 10.0.0.5:9000 --bucket test --path-style --op all --out minio
```

It has no dependencies, builds to a single static binary, and its report is
one self-contained HTML file that makes no network requests.

## Why the phase breakdown matters

```
operation           size   conc throughput      ops/s  ttfb p50  ttfb p99  reuse
GET                  8M      16  957 MiB/s      119.6     4.2ms    31.4ms   100%
```

Two profiles can show the same throughput for completely different reasons.
The one whose time is mostly *waiting for the first byte* is latency-bound:
the endpoint is thinking, and adding concurrency will raise aggregate
throughput. The one whose time is mostly *moving data* is bandwidth-bound, and
wants larger objects or parts instead. hector says which, per cell, in words.

And if `reuse` is not near 100%, much of what you are measuring is connection
setup rather than storage. That is the single most common reason S3 numbers
are wrong, and almost nothing else reports it.

## What it measures

| Operation | What it tells you |
|---|---|
| PUT | single-request upload; the common case below about 100 MiB |
| Multipart PUT | how part size and part parallelism affect large uploads |
| GET | whole-object read |
| Ranged GET | partial read, which is how applications really consume large objects |
| HEAD | the cheapest round trip an endpoint serves, so it measures the latency floor |
| LIST | scales with key count rather than object size, so it is measured apart |
| COPY | server-side copy; no bytes cross the client |
| DELETE | the other half of a lifecycle, and often the slowest |

Each runs across a grid of **object size x part size x concurrency x storage
class**, and the report draws any two of those axes as a surface with the
others held at values you pick.

## Storage classes

```sh
hector -e s3.amazonaws.com -b my-bucket --op put,get \
       --storage-class STANDARD,STANDARD_IA,GLACIER_IR --out tiers
```

`--storage-class` is the tier to write into, and it sweeps like every other
grid flag. Objects are seeded into each tier separately, so a GET cell for
STANDARD_IA reads an object that is really in STANDARD_IA — reading out of a
tier is as much of the question as writing into one.

Two tiers never share an object: the key carries the class, so a leak between
them is impossible rather than merely unlikely.

hector knows what the tiers cost you:

- **GLACIER and DEEP_ARCHIVE cannot be read** without restoring first, so GET,
  ranged GET and COPY are skipped for them and the run says so. The write,
  HEAD, LIST and DELETE cells still run. GLACIER_IR reads normally.
- **Minimum billable duration.** A profile writes objects and deletes them
  minutes later. In DEEP_ARCHIVE that is billed as 180 days. hector warns.
- **Minimum billable object size.** The IA and archive classes bill 128 KiB
  per object, so a profile of 4 KiB objects costs 32 times what it looks like.
  hector warns about that too.

Anything hector does not recognise is sent as given, with a note in case it
was a typo — an S3-compatible endpoint's own tiers are nobody else's business.

## Quick start

```sh
# check credentials, addressing and TLS without measuring anything
hector endpoint -e https://s3.us-east-1.amazonaws.com -b my-bucket

# a first profile: PUT and GET at the default size and concurrency
hector -e https://s3.us-east-1.amazonaws.com -b my-bucket --out first

# the scaling question: where does this endpoint stop getting faster?
hector -e s3.amazonaws.com -b my-bucket --op get -c 1,4,16,64,128 -s 1m,64m --out scale

# which tier should this data live in?
hector -e s3.amazonaws.com -b my-bucket --op put,get -s 1m,64m \
       --storage-class STANDARD,STANDARD_IA,GLACIER_IR --out tiers

# the part-size question, for large uploads
hector -e s3.amazonaws.com -b my-bucket --op multipart -s 1g --part 8m,16m,64m --out parts

# what does this proxy cost me?
hector -e origin:9000 -b b --path-style --op get --label direct --out direct
hector -e proxy:8080  -b b --path-style --op get --label proxy  --out proxy
hector compare direct.json proxy.json --html cost-of-proxy.html

# three machines at once, when one client is not the limit
hector -e s3.amazonaws.com -b my-bucket --op get -c 64 -s 64m \
       --cluster-host prof1 --cluster-host prof2 --cluster-host prof3 --out cluster

# check hector itself against its own built-in endpoint
hector selftest
```

Credentials come from `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, or
`--access-key` and `--secret-key`. There is no credential-file or instance-
metadata lookup: a profiler should use the keys it was told to use.

`hector -h` lists every flag.

## Reading the report

`--out NAME` writes `NAME.json` and `NAME.html`. Open the HTML anywhere; it is
self-contained.

- **Surface** is the landscape. Pick which two of object size, part size and
  concurrency to plot with **Across** and **Into the page**, and which value to
  hold the third at with **At**. Drag to rotate, click a point to pin it.
- **Heatmap** is the same numbers as a table.
- **Slices** cuts the surface into lines, one per value of the other axis.
- **Where the time goes** is the phase breakdown: one bar per cell, split into
  DNS, connect, TLS, send, wait, read, and whatever the client spent off the
  wire. This is the view to reach for when a number looks wrong, and it works
  even for a profile of a single size at a single concurrency.
- **Measure** re-colours everything by throughput, operations per second, TTFB
  percentiles, latency percentiles, phase shares, connection reuse, failure
  rate or throttling.

Add a second result with **Add a result to compare** and every view switches to
showing the change between them.

## The two clients

`--client raw` (the default) speaks HTTP directly. It signs with its own SigV4,
owns the connection pool and the retry policy, and captures every phase. What
it measures is the endpoint.

`--client sdk` goes through the AWS SDK for Go v2, so what it measures is what
an application built on the SDK would see, its retry and pooling behaviour
included. It is handed the same connection pool the raw client uses, so a
comparison between the two is a comparison of clients rather than of two
different pools.

That comparison is worth running. The phase breakdown includes **In the
client** -- everything an operation spent off the wire: signing, marshalling,
waiting for a connection, sleeping between retries. Against a fast endpoint
the raw client adds a few percent and the SDK can add half the operation, and
neither number shows up anywhere else.

The SDK is a large dependency tree, so it is opt-in. The default build is
dependency-free and static; `./build.sh --with-sdk` produces a binary that
also has the SDK backend, and needs network access once to fetch it.

## Settings that decide what you are measuring

| Flag | Why it matters |
|---|---|
| `--max-idle-conns N` | Below your concurrency, every request pays for a new connection and you are measuring TLS, not storage. Default 128. |
| `--retries N` | Defaults to **0**. Retrying hides throttling and errors, which are usually the most useful thing a profile can tell you. |
| `--no-keep-alive` | Deliberately measure the cost of connection setup. |
| `--sign-payload` | Hash bodies instead of `UNSIGNED-PAYLOAD`. That is SHA-256 over every uploaded byte, on your CPU, and it is included in the upload rate. |
| `--storage-class C` | The tier to write into; repeat or comma-separate to sweep. Objects are seeded per tier, so reads measure that tier too. Default: no header, so the bucket's own default applies. |
| `--pattern` | Default is incompressible random data with every 4 KiB block uniquely stamped. An endpoint that compresses or deduplicates will serve zeroes from almost nothing. `compress:N` and `dedupe:N` measure data reduction on purpose. |
| `--warmup N` | Unmeasured operations first, so the connection pool is warm before anything is recorded. Default 2. |

## Housekeeping

Every run works under a unique prefix (`hector-XXXXXXXX/`), so two profiles
against one bucket cannot interfere, and deletes everything it created when it
finishes. `--keep` leaves the objects behind. A failed multipart upload is
aborted rather than left as parts you would keep paying for.

## Building

| Platform | Run |
|---|---|
| Linux, macOS, FreeBSD | `./build.sh` |
| Windows | `build.cmd`, or `.\build.ps1` in PowerShell |

The script reuses an installed Go 1.22 or newer, or downloads the current
release, verifies its SHA-256 and installs it under your home directory. No
administrator rights, nothing outside that directory changes. `--cross` builds
every supported platform; `--with-sdk` adds the SDK backend.

## Profiling from several machines

One client usually is not the limit anyone cares about: a single machine runs
out of CPU signing requests, of descriptors, or of network long before object
storage runs out of anything.

```sh
hector -e https://s3.us-east-1.amazonaws.com -b my-bucket \
       --cluster-host prof1 --cluster-host prof2 --cluster-host prof3 \
       --op get -c 16,64 -s 64m --out cluster
```

Every node runs the same grid, released together and stopped together, and
the results are merged: histograms bucket by bucket, so the percentiles are
the cluster's rather than an average of averages. The report keeps the
per-node split, because a total that came mostly from one machine is not an
endpoint's ceiling.

The master starts each agent over ssh and needs one inbound port; the agents
dial out, which is what firewalls and NAT let through. `--cluster FILE` reads
the nodes from a file instead, one host per line with an optional
`exec=/path/to/hector`. `--cluster-no-launch` prints the agent command for
you to run yourself.

Agents take credentials from their own environment, so nothing secret crosses
the control connection. That connection is **neither encrypted nor
authenticated** beyond a per-run token sent in the clear, so use it on a
network you trust.

`hector selftest --cluster-host ...` runs the whole thing against the
built-in endpoint, which answers "is my cluster set-up right?" without
touching real storage.

## What it does not do

- **Versioned buckets, tagging, object lock, SSE-C.** Not measured.
- **S3 Select, batch operations.** Out of scope.

## Testing

hector carries an S3-compatible endpoint in-process (`internal/s3test`) that
**verifies SigV4** rather than ignoring it, and can inject latency, throttling
and failures. Everything is tested against it: the full object lifecycle, keys
needing escaping, multipart including abort-on-failure, connection reuse with
and without keep-alive, throttle accounting, the retry policy, and that a
first-byte delay shows up as TTFB rather than smearing into body time.

That endpoint verifies signatures the way a real one does: it reads
`SignedHeaders` off the request and canonicalizes exactly those, rather than
deciding for itself what was signed. So it holds both backends to the same
standard, and hector's own SigV4 is checked against the AWS SDK's on every
request the SDK backend makes.

Cluster mode is tested as a real cluster: a master on a real port, agents on
real TCP connections, checking that every node's work reaches the merged
total, that nodes cannot touch each other's keys, that a node which cannot
reach the bucket says so before the run starts, that a wrong token is
refused, and that closing the master does not leave agents behind.

`hector selftest` runs a real profile against that endpoint, and takes the
cluster flags too. The numbers describe your loopback, not storage — the
point is that hector works.

The SigV4 signer is checked against the AWS SDK's own signer, byte for byte,
across eight cases including the S3 path-escaping rule that differs from every
other AWS service. Those signatures are kept as golden values so the
dependency-free build stays verified; `go test -tags sdk ./internal/sigv4/`
re-checks them against the live SDK.

Everything runs clean under `go test -race`.

## Relationship to achilles

hector shares its reporting engine, latency histograms and data generator with
achilles, a filesystem benchmark. It deliberately shares **none** of achilles'
iozone-derived material: no iozone test semantics, flag vocabulary, report
format or data pattern. hector is its own tool with its own lineage.
