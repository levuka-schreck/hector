package cli

// Usage is printed for -h.
const Usage = `hector: profile an S3 endpoint.

Measures what each request costs and where the time goes -- DNS, connect,
TLS, request, time to first byte, body -- across a grid of object size,
part size and concurrency, then draws it.

Usage:
  hector [options] --endpoint URL --bucket NAME
  hector report RUN.json... [-o report.html] [--csv F]
  hector compare BASE.json NEW.json [--threshold PCT] [--html F]
  hector endpoint --endpoint URL --bucket NAME     probe and describe, measure nothing
  hector selftest                                  profile the built-in endpoint
  hector agent --master HOST:PORT                  node side of a cluster profile
  hector version

Endpoint:
  -e, --endpoint URL    https://s3.us-east-1.amazonaws.com, or host:port
  -b, --bucket NAME     bucket to use (it must already exist)
      --prefix P        put every object under this prefix
      --region R        signing region (default us-east-1)
      --path-style      bucket in the path, which MinIO, Ceph and most proxies need
      --access-key K    or $AWS_ACCESS_KEY_ID
      --secret-key K    or $AWS_SECRET_ACCESS_KEY
      --session-token T or $AWS_SESSION_TOKEN
      --client raw|sdk  raw speaks HTTP directly and measures the endpoint;
                        sdk goes through the AWS SDK and measures what an
                        application using it would see (needs a build with -tags sdk)

What to measure:
      --op LIST         put, multipart, get, range, head, list, copy, delete, or all
                        (default put,get; repeat the flag or use commas)
  -s, --size SIZE       object size, repeat to sweep (default 8m)
      --part SIZE       multipart part size, repeat to sweep (default 8m, minimum 5m)
  -c, --concurrency N   parallel workers, repeat to sweep (default 8)
      --storage-class C the tier to write into, repeat or comma-separate to
                        sweep: STANDARD, STANDARD_IA, ONEZONE_IA, GLACIER_IR,
                        INTELLIGENT_TIERING, GLACIER, DEEP_ARCHIVE, or an
                        endpoint's own. Objects are seeded into each tier, so
                        reads measure that tier too. Default: no header, so
                        the bucket's own default applies
      --part-parallel N parts uploaded at once within one object (default 4)
  -n, --objects N       objects per worker per cell (default 20)
  -d, --duration D      run each cell for this long instead of a fixed count
      --warmup N        unmeasured operations per worker first (default 2)
      --range SIZE      bytes a ranged GET asks for (default 1m)
      --list-keys N     max-keys for a LIST (default 1000)

Client behaviour -- these decide whether you measure the endpoint or yourself:
      --max-idle-conns N   idle connections kept per host (default 128).
                           Below the concurrency, every request pays a new
                           connection and you are measuring TLS, not storage
      --no-keep-alive      open a new connection per request, to see that cost
      --retries N          retry failed requests N times (default 0, so
                           throttling and errors show up in the numbers)
      --sign-payload       hash bodies instead of UNSIGNED-PAYLOAD; this is
                           client-side SHA-256 over every uploaded byte
      --http2              allow HTTP/2      --insecure  skip TLS verification
      --dial-timeout D     --response-timeout D

Data:
      --pattern P       random (default, incompressible), zero, compress:PCT, dedupe:PCT
      --seed N          fix the data and access order for a reproducible run

Output:
      --out PREFIX      shorthand for --json PREFIX.json --html PREFIX.html
      --json F  --html F  --csv F
      --label TEXT      name this run in reports and comparisons
      --histograms      keep full latency histograms in the JSON
      --keep            leave the objects behind (default is to delete them)
      --rest D          pause between cells      -q, --quiet  progress only

Cluster -- one client often cannot saturate an endpoint. Every node runs the
same grid and the results are merged, so the total describes the endpoint:
      --cluster-host HOST   add a node; repeat for each one
      --cluster FILE        or read the nodes from a file, one host per line
      --cluster-port PORT   master control port (default 20051)
      --cluster-advertise H how agents should reach this master, if its own
                            name is not routable from the nodes
      --cluster-no-launch   print the agent command instead of running it over ssh
      --cluster-timeout D   how long to wait for agents to join (default 1m)
      --launcher CMD        remote shell (default $RSH, else ssh)
  Agents need the same credentials, which they take from their own
  environment: nothing secret crosses the control connection, and that
  connection is neither encrypted nor authenticated beyond a per-run token,
  so use it on a network you trust.

Examples:
  hector -e https://s3.us-east-1.amazonaws.com -b my-bucket --out aws
  hector -e 10.0.0.5:9000 -b test --path-style --op all --out minio
  hector -e proxy:8080 -b b --path-style -c 1,4,16,64 -s 1m,64m --op get --out scale
  hector -e s3.amazonaws.com -b b --op multipart -s 1g --part 8m,16m,64m --out parts
  hector -e s3.amazonaws.com -b b --storage-class STANDARD,STANDARD_IA,GLACIER_IR --out tiers
  hector compare direct.json viaproxy.json --html cost-of-proxy.html
  hector -e s3:9000 -b b --path-style --cluster-host n1 --cluster-host n2 --out pair
`

// AgentUsage is what "hector agent -h" prints. An agent takes no profile
// settings of its own on purpose: everything arrives from the master, which
// is what guarantees every node runs the same grid.
const AgentUsage = `hector agent --master HOST:PORT --token TOKEN --node N

The node side of a cluster profile. A master normally starts these for you
over ssh; run them by hand only with --cluster-no-launch, using exactly the
command the master prints.

      --master HOST:PORT  where the master is listening
      --token TOKEN       the run token the master issued
      --node N            which line of the node list this machine is

Credentials come from this machine's own AWS_ACCESS_KEY_ID and
AWS_SECRET_ACCESS_KEY, so no secret crosses the control connection.
`
