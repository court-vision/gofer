# gofer

[Court Vision](https://github.com/court-vision)'s orchestration repo: it decides when work runs and in what order, and carries signals between the other services, to browsers and to people. It runs errands and owns none of the work: no tables, no rules about teams. (Named `cron-runner` until December 2026.)

Six Railway services build from here. Each runs one binary, and the binary, its folder, its Dockerfile and its Railway service share a name:

| Service | Folder | Dockerfile | What it does |
|---|---|---|---|
| `clock` | `cmd/clock` | `Dockerfile.clock` | The clocks for outside sources, which can't tell us when they change. See **Jobs**. |
| `live-wire` | `cmd/live-wire` | `Dockerfile.live-wire` | Streams live stats and plays to open browsers. See **The live wire**. |
| `flows` | `cmd/flows` | `Dockerfile.flows` | The durable flows Restate runs: a team's pickups, lanes and asks, the game nights, and the outside sources with what follows from them. See **Durable flows on Restate**. |
| `notifier` | `cmd/notifier` | `Dockerfile.notifier` | Sends a push or an email to a user, for any service that asks. See **The notifier**. |
| `watcher` | `cmd/watcher` | `Dockerfile.watcher` | Asks every service once a minute whether it is up, and tells Discord when one isn't. See **The watcher**. |
| `restate` | `restate` | `Dockerfile.restate` | Restate's server: the pinned image, its settings and its key maker. |

`clock` is a small, always-on Go service: an in-process cron scheduler with six jobs. Two are the live games: which are coming, and the box scores of those that are on. The other four are beats, each a signed message that tells an outside source's flow that it is time to read. Everything else that runs at a time or after something else is a durable flow, with a timer of its own.

## How the clock fits into Court Vision

```
 clock (one Railway service, one Go process)
 ┌──────────────────────────────────────────┐
 │ gocron scheduler (UTC)                   │  GET, POST /v1/internal/live-games/nba
 │   live-games: when does each game start  │
 │   live-stats, each game every 5 s ───────┼──────────────────────────────────────────►  data-platform ──writes──► PostgreSQL
 │      its answer: the sheet ──────────────┼──►  live-wire ──► browsers                     ▲                         (nba.*)
 │                  plays that are due ─────┼──────────────────────────────────────────────  │
 │                  where the night stands ─┼──►  restate ──► flows ── a look at a time ─────┤
 │   availability, news, player-profiles,   │        ▲                                       └──►  backend, features
 │   schedule-sync: one beat each ──────────┼────────┘
 │ HTTP :8082   GET /health, GET /status    │
 └──────────────────────────────────────────┘
```

A call should be one that has work (James, 2026-12-13: "there should be no concept of a no-op event"). A clock is only for an outside source (the NBA, ESPN, the news feeds), never to find out whether our own data changed: a flow holds the time of its own next look, and what follows from a change follows from the look, or the command, that made it. No other service polls or loops.

## Tech stack

- **Go 1.25**, standard library `net/http`
- [`gocron/v2`](https://github.com/go-co-op/gocron) — in-process cron scheduler (robfig/cron syntax)
- [`zerolog`](https://github.com/rs/zerolog) — structured JSON logging
- [`huma`](https://huma.rocks) and [`webpush-go`](https://github.com/SherClockHolmes/webpush-go): the notifier's contract and its pushes
- Built as static binaries (`CGO_ENABLED=0`), one per service, into `FROM scratch` images (Restate's is its own pinned image)

## Directory structure

```
gofer/
├── cmd/
│   ├── clock/main.go          # Loads config, builds client + reporter, registers jobs, starts scheduler + HTTP server
│   ├── live-wire/main.go      # The live wire's server
│   ├── notifier/main.go       # The notification service, and its contract (`notifier contract`)
│   ├── watcher/main.go        # Asks every service whether it is up
│   └── flows/main.go          # The flows service: serves the flows to Restate and registers them with it
├── restate/
│   ├── entrypoint.sh          # Restate's startup: its request identity key, then the server
│   └── keygen/main.go         # Makes that key on the first boot
├── internal/
│   ├── config/config.go       # The clock's env var loading and validation (global settings only)
│   ├── addresses/             # Reads a setting that lists services (name=address), for the clock and the watcher
│   ├── jobs/registry.go       # THE job table — one JobDef per scheduled job
│   ├── jobs/live.go           # The clock of a sport's live games: which are coming, and when each is read
│   ├── jobs/tick.go           # A beat for an outside source, sent to its flow
│   ├── jobs/plays.go          # Reads the plays of the games a live-stats answer says are due, beside that job
│   ├── jobs/hardware.go       # Has every service measure the memory and processor it takes
│   ├── scheduler/scheduler.go # gocron wrapper: UTC, singleton mode, per-job timeout, run history
│   ├── task/                  # Task interface + TriggerTask (fire-and-forget POST)
│   ├── pipeline/client.go     # HTTP client: PostEndpoint (+ retries)
│   ├── retry/retry.go         # Exponential backoff with Retry-After support
│   ├── reporter/reporter.go   # How each run went, as the metric job.run, and what alerts
│   ├── server/server.go       # GET /health (Railway healthcheck, version), GET /status and GET /working
│   ├── ingress/               # Sends signed messages to the flows' objects: the client, and what the clock says of the night
│   ├── notify/                # The notification service: its contract, the sender, push, email, the database and its user (role.sql)
│   ├── watch/                 # The watcher: its rounds, what it says, and Discord
│   ├── working/               # GET /working, by which the clock and the flows tell the watcher that work gets done
│   ├── wire/                  # The live wire: sheet diffs, topics, the stream hub and server, and the clock's forwarder
│   ├── flows/                 # The durable flows Restate runs (pickups, stream lanes, asks, game nights, outside sources, leagues, settings), their steps' clients, registration
│   └── logger/                # zerolog setup (JSON or console), and the same for libraries that write to slog
├── Dockerfile.clock           # One per service (Railway: RAILWAY_DOCKERFILE_PATH)
├── Dockerfile.live-wire
├── Dockerfile.notifier
├── Dockerfile.watcher
├── Dockerfile.flows
├── Dockerfile.restate
├── .env.example               # The clock's local defaults; copy to .env
├── go.mod
└── go.sum
```

## Jobs

All schedules are evaluated in **UTC** (`gocron.WithLocation(time.UTC)`). NBA game times are US/Eastern, which is UTC-4 (EDT) from mid-March to early November and UTC-5 (EST) otherwise, so a job at a fixed UTC hour moves by one in Eastern time. `live-games` and `live-stats` use a six-field expression whose first field is seconds (`WithSeconds: true`), and pass over every tick with nothing to do ([`live.go`](internal/jobs/live.go): not called, reported or logged); the others are standard five-field cron. What follows the fantasy day's turn at 3 AM ET is a flow's own timer (`Calendar/day-turn`).

| Job | UTC schedule | Eastern equivalent | What it calls | What it does |
|---|---|---|---|---|
| `live-games` | `*/5 * * * * *` (6-field), resting | when the clock starts, then daily 9:00 AM EDT (8:00 AM EST) | data-platform `GET /v1/internal/live-games/nba` | The NBA games of tonight and the next two days: when each starts and how it stands. It is what `live-stats` goes by. Asked for again each minute until it is answered; until then the clock goes by the list it has. If the night is over already, it says so, and that goes to the night's flow. |
| `live-stats` | `*/5 * * * * *` (6-field), resting | each game every 5 s, from half an hour before its own tip until it is stored | data-platform `POST /v1/internal/live-games/nba` | Reads the box scores of the games it names, all that are due in one call. The answer says how each game stands: `ahead`, `on`, `final` (over, and read some minutes more, since the NBA corrects) or `stored`, and one that is stored isn't asked for again. A game that was moved is waited for at its new start. One that hasn't begun an hour after its start is asked for every 5 minutes. With no game due there is no call. The answer also carries the night's sheet for the live wire, names the games whose plays are due (`data.plays_due`), which the clock then asks for on their own (reported as `live-plays`; see **Plays** under **The live wire**), and says where the night stands (`data.night`), which goes to the night's flow. |
| `availability` | `*/2 * * * *` | every even minute, all day | the flows' `Source/availability` | A look (one `nba.games` read unless a feed is due): ESPN's injury list every 10 min and every beat in the 90 min before a tip, ESPN fantasy every 15 min on a game day from 11 AM ET (hourly otherwise), each game's box score in the 35 min before its tip. Its slots assume even minutes. |
| `news` | `*/5 * * * *` | every 5 minutes, all day | `Source/news` | ESPN's injury notes, Rotowire's newest items and a third of the ESPN per-player watch set (tracked rosters plus the most-rostered others) every beat, RealGM one beat in three. The data-platform counts beats in 5-minute slots. |
| `player-profiles` | `55 10 * * *` | daily 6:55 AM EDT (5:55 AM EST) | `Source/profiles` | Every active player's team and profile (one NBA call, a few seconds), and a new player's `nba.players` row: the only daily read of who plays where. Five minutes before the preseason snapshot, which needs today's rosters. |
| `schedule-sync` | `0 12 * * *` | daily 8:00 AM EDT (7:00 AM EST) | `Source/schedule` | Future `nba.games` rows (tip-off times, moved or postponed games) from the NBA CDN feed. An hour before `live-games`, and daily because a playoff round's games are only set days ahead. |
| `hardware` | `*/5 * * * *` | every 5 minutes | `/hardware` of each service in `HARDWARE_SERVICES` | Has every service measure the memory and processor it takes (**Hardware**, below). Not in the registry but in [`hardware.go`](internal/jobs/hardware.go). Registered only when `METRICS_URL` and `METRICS_TOKEN` are set. |

The four between `live-stats` and `hardware` are **beats** ([`tick.go`](internal/jobs/tick.go)): one signed message to the source's object, which has the data-platform read the source and passes on what changed (**The outside sources**). A beat Restate doesn't take is sent again until the job's timeout, and only then is it one that failed (the metric `clock.beat`); the read itself is a run of the job, which the flows measure.

Job-level settings that apply to all of the above:

- **Singleton** — every job runs in `LimitModeReschedule`: if the previous run is still in flight, the new tick is skipped.
- **Timeout** — a beat goes on being sent for 90 s (`availability`), 4 minutes (`news`) or an hour (the two daily ones). `live-games` and `live-stats` have none: their requests are bounded by `REQUEST_TIMEOUT` and `MAX_RETRIES`. `hardware` has 20 s, and each service it asks 10.
- **Measuring** — every call of `live-games`, `live-stats` and `live-plays` is a point of the metric `job.run` ([`reporter.go`](internal/reporter/reporter.go)): the job, when it started, how long it took, the HTTP status, whether it took more than one try (the label `retried`), and the request's id. What an answer or an error said is only in the log.

All of this but `hardware` lives in one file: [`internal/jobs/registry.go`](internal/jobs/registry.go). The table above is asserted by `internal/jobs/registry_test.go`, so a schedule edit has to be made in both places.

### Hardware

A service's metrics client (the repo [moxie](https://github.com/court-vision/moxie)) reads what its container takes and pushes that itself, but it has no clock. This one is it (James, 2026-12-29: "This is the type of thing it was made for"): every five minutes the clock calls `POST /hardware` on each service in `HARDWARE_SERVICES`, all at once and with `METRICS_TOKEN`, and measures its own container beside that. It keeps none of the numbers. How often is `hardwareClock` in [`hardware.go`](internal/jobs/hardware.go), and nothing else goes by it.

- **A service that doesn't answer** costs the others nothing, and isn't asked twice: the next reading is five minutes off. Each ask is a point of the metric `hardware.asked`, which is a warning in the morning's email after twelve misses in a row, an hour. So its runs aren't points of `job.run`.
- **A new service** needs the route, one line with the metrics client, and a line in `HARDWARE_SERVICES`. `postgres` in it is a route of the data-platform's, which has the database read the same files.
- **Leave out a service that sleeps when idle** (`sqlmate`), since asking would keep it awake.

## Running locally

**Prerequisites:** Go 1.25+, a `PIPELINE_API_TOKEN` for the data-platform you are pointing at (use a dev deployment, never production, unless you mean to trigger real pipelines), and an address for Restate's ingress (nothing has to answer there to work on `live-stats`: what isn't taken is logged and sent again).

```bash
cp .env.example .env      # then fill in PIPELINE_API_TOKEN
source .env
go run ./cmd/clock        # scheduler starts immediately; GET http://localhost:8082/status

go build ./... && go vet ./... && go test ./...
docker build -f Dockerfile.clock -t clock .
```

Jobs fire on their real UTC schedule, so a local run mostly idles. What a flow runs is run by hand through the data-platform's own routes and dashboard (its README lists them).

## Environment variables

All defined in [`internal/config/config.go`](internal/config/config.go). Durations are Go `time.ParseDuration` strings (`30s`, `15m`, `2h`) — a bare number is silently ignored and the default is used.

| Variable | Required | Default | Description |
|---|---|---|---|
| `DATA_PLATFORM_URL` | yes | `https://data.courtvision.dev` | Origin of the **data-platform** (named `BACKEND_URL` until 2026-12). Live stats and the plays are asked of it. |
| `PIPELINE_API_TOKEN` | yes | — | Bearer token sent on every request (`Authorization: Bearer <token>`), and the key that signs what goes to the flows. |
| `RESTATE_INGRESS_URL` | yes | — | Restate's ingress (`http://${{restate.RAILWAY_PRIVATE_DOMAIN}}:8080`), through which the clock tells the flows where the night stands and that a source's beat has come. Missing, or not a URL, the clock doesn't start. |
| `LIVE_WIRE_URL` | no | — | Origin of the **live wire** (see **The live wire**), on Railway's private network. Each live-stats answer's sheet is sent to `$LIVE_WIRE_URL/v1/sheet`, and what each read of the plays changed to `/v1/plays`. Unset (or no token): they go nowhere (the plays are still read, and kept). |
| `LIVE_WIRE_TOKEN` | no | — | Bearer token for the live wire; a reference to the wire's variable of the same name. |
| `METRICS_URL`, `METRICS_TOKEN` | no | — | The metrics proxy (the repo [moxie](https://github.com/court-vision/moxie)), which hears how every run and every beat went: its private URL, and its bearer, which every service that sends to it has. With them the clock also runs `hardware`. Without both nothing is measured, so no job that keeps failing alerts. One without the other, and the clock doesn't start. |
| `HARDWARE_SERVICES` | no | — | Whom `hardware` asks: `name=address`, one a line, the address being private and of the route, `features=http://${{features.RAILWAY_PRIVATE_DOMAIN}}:${{features.PORT}}/hardware`. Unset: the clock measures itself alone. |
| `MAX_RETRIES` | no | `3` | Retries per trigger on network errors, `429`, and `5xx`. |
| `INITIAL_BACKOFF` | no | `2s` | First retry delay. |
| `MAX_BACKOFF` | no | `30s` | Ceiling for exponential backoff. |
| `BACKOFF_FACTOR` | no | `2.0` | Multiplier applied per attempt. |
| `REQUEST_TIMEOUT` | no | `30s` | Per-request HTTP timeout (independent of the job `Timeout`, which bounds the whole run including retries). |
| `HTTP_PORT` | no | `$PORT`, else `8082` | Port for `/health` and `/status`. Falls back to `PORT` (which Railway injects and points its healthcheck at) before the default, so leave both unset on Railway. |
| `DRAIN_TIMEOUT` | no | `30s` | On `SIGTERM`/`SIGINT`, how long to wait for in-flight jobs before exiting. |
| `LOG_LEVEL` | no | `info` | `debug`, `info`, `warn`, or `error`. |
| `LOG_JSON` | no | `true` | `true` for JSON lines (production), `false` for a human-readable console writer. |

Job-specific settings (endpoints, schedules, timeouts) are deliberately **not** environment variables — they live in the registry so a change is a reviewed commit, not a Railway variable edit.

## HTTP endpoints

The process listens on `HTTP_PORT`, falling back to `PORT` and then `8082`. Its three routes are unauthenticated and read-only.

### `GET /health`

Railway health check. Always `200` while the process is running — the scheduler has no external dependency to gate on (the data-platform's own `/health` covers the database).

```json
{"status":"ok","uptime":"3h12m5s","jobs":5,"version":"270eb2e"}
```

`version` is the first seven characters of `RAILWAY_GIT_COMMIT_SHA`, or `dev` outside Railway — the quickest way to confirm which commit a deployment is running.

### `GET /working`

What the watcher asks (see **Alerting**): `200 ok` while clock runs end well, `503 nothing got done for 11 minutes` once none has for ten. Those of `hardware` don't count: it ends well as long as the services answer, whatever becomes of the clock's real work.

### `GET /status`

Scheduler uptime plus the runtime state of every registered job — `next_run` from gocron, and the last result, error, duration, total run count and the last 20 runs from the scheduler's in-memory ring buffer. State resets on restart; durable history is the metric `job.run`, which the ops dashboard draws the scheduler's timeline from.

```json
{
  "scheduler": "running",
  "uptime": "3h12m5s",
  "jobs": [
    {
      "name": "live-stats",
      "schedule": "*/5 * * * * *",
      "last_run": "2026-11-01T02:15:30.412Z",
      "next_run": "2026-11-01T02:15:35Z",
      "last_result": "success",
      "last_duration": "212ms",
      "run_count": 1234,
      "recent_runs": [
        { "triggered_at": "2026-11-01T02:15:30.2Z", "duration_ms": 212, "result": "success" }
      ]
    },
    {
      "name": "schedule-sync",
      "schedule": "0 12 * * *",
      "next_run": "2026-11-01T12:00:00Z",
      "last_result": "never",
      "run_count": 0
    }
  ]
}
```

`last_result` is one of `never`, `running`, `success`, `failure`; `last_error` is present only after a failure.

## Retry behavior

Every call of the data-platform goes through `internal/retry` (a beat has its own: 2 s, doubling to a minute, until its job's timeout):

- Retries on network errors and on `429`, `500`, `502`, `503`, `504` (any `5xx`)
- Exponential backoff `INITIAL_BACKOFF * BACKOFF_FACTOR^attempt`, capped at `MAX_BACKOFF`
- Honors `Retry-After` on `429`
- Does **not** retry other `4xx` (bad request, bad token, unknown route)
- Stops early if the job's context is cancelled (timeout or shutdown)

A run that exhausts its retries has failed, with the last HTTP status, and the next scheduled tick tries again from scratch.

What is measured goes out in batches from a queue in memory, and nothing waits for it. While the metrics proxy is down it is kept and sent later, up to as many points as the proxy lets a service hold (5,000: about three and a half hours of a night of games). Past that the oldest runs that went well make room, and `metrics.lost` counts them: they are gone from the timeline for good. A restart meanwhile loses all of it.

## Alerting

The clock sends no alert itself and carries no Sentry SDK. Three layers cover it:

- **Job failures** alert through the metrics proxy: a *streak* of failed runs of a job (`job.run`, whose rules are in [`reporter.go`](internal/reporter/reporter.go) — e.g. nine `live-stats` failures in a row, 45 s at its 5 s tick), and again once it is over. A single failed run is noise by design, since the next one is the retry. Three beats of one source in a row that Restate didn't take alert as well (`clock.beat`, in [`tick.go`](internal/jobs/tick.go)). The alerts reach the owners by push.
- **A crashed or restart-looping process** is caught by Railway: the project webhook (deploy failed, crashed, out of memory) posts to the data-platform's `/v1/webhooks/railway`, which alerts the owners, and the service's healthcheck path is `/health`.
- **A hung process or stopped clocks** measure nothing, so the [watcher](#the-watcher) asks. `GET /working` on the clock answers `503` once no run has ended well for ten minutes (something does every two minutes all day: the `availability` beat). A beat that Restate took proves nothing about the data-platform, so `flows` has a `GET /working` of its own: `503` once no source's read that a beat asked for has gone well for ten minutes. A run that a timer of the flows set off doesn't count there, so it can't cover for clocks that have stopped.

For a manual look, `GET /health` says which commit is running and `GET /status` shows every job's last result, last error and next fire time. Every run has a `correlation_id` that the service it called has on its `http_request` line (see Logging), so a failed run can be followed into the request it made.

## Adding a job

1. Append a `scheduler.JobDef` to `RegisterAll` in [`internal/jobs/registry.go`](internal/jobs/registry.go):

   ```go
   {
       Name:      "my-job",
       Schedule:  "30 11 * * *",   // UTC; add WithSeconds: true for a 6-field expression
       Singleton: true,
       Timeout:   5 * time.Minute,
       Task:      &task.TriggerTask{Client: client, Endpoint: "/v1/internal/pipelines/my-endpoint?some=param", JobName: "my-job", Log: named("my-job"), Reporter: rep},
   },
   ```

   A `TriggerTask` POSTs `$DATA_PLATFORM_URL` + endpoint (query strings are preserved) and measures the run under its name. For anything else, implement `task.Task` (`Name()` + `Run(ctx) error`) and pass that instead.

   A job here is a clock, so it is for an outside source, and a new one is best a **beat**: a key of the flows' `Source` object (`ingress.Sources`, `sourceRuns` in [`platform.go`](internal/flows/platform.go) and the data-platform's look at it), so that a failed read is tried again and what follows from it is passed on. Work that runs at a time of its own, or after something else, isn't a job: it is a flow, or a job of the `Calendar` object, which the data-platform adds on its own side.

2. Add a row to the `expected` table in `internal/jobs/registry_test.go`, and ideally a window-edge case in `TestScheduleNextFire`. `go test ./...` then proves the expression parses under gocron with the right seconds flag.

3. Add a row to the **Jobs** table above.

4. If the data-platform dashboard should attribute a pipeline to the new job, add the mapping to `PIPELINE_CRON_JOB_MAP` in the data-platform's `api/v1/dashboard.py`.

Nothing else changes: `cmd/clock/main.go` registers whatever the registry returns, and `/status` picks the job up automatically.

## Railway deployment

The `clock` service, built from `Dockerfile.clock` (`RAILWAY_DOCKERFILE_PATH`), always on (this is **not** a Railway cron-schedule service — the process schedules itself).

- Variables: `DATA_PLATFORM_URL` (the data-platform on the private network, `http://data-platform:8001`), `PIPELINE_API_TOKEN` (must match the data-platform's), `RESTATE_INGRESS_URL`, `LIVE_WIRE_URL` and `LIVE_WIRE_TOKEN` (see **The live wire**), `METRICS_URL`, `METRICS_TOKEN` and `HARDWARE_SERVICES` (see **Hardware**), optionally `LOG_LEVEL`.
- Health check: `GET /health` on Railway's `PORT` (the service falls back to it when `HTTP_PORT` is unset). Always `200` while the process runs, so a failing check means the process is down, not degraded.
- Alerts: none from this service — see **Alerting**. The project webhook for failed, crashed and out-of-memory deploys points at the data-platform's `/v1/webhooks/railway`.
- Restart policy: always. On `SIGTERM` the scheduler stops accepting ticks, in-flight runs get `DRAIN_TIMEOUT` to finish, then the HTTP server closes.
- A redeploy mid-window is safe: the new process asks for the list of games first, which says how each one stands and whether the night is over, and goes on from there. Only a restart across 10:55 or 12:00 UTC skips that day's read of the profiles or of the schedule.

## The live wire

The live wire streams live stats and plays to the browsers that have the app open, and tells them when a fantasy league has changed, as server-sent events. It is a small pub/sub: the clock and the flows publish, a stream subscribes to topics, and the wire sends each event to the streams that take it. It is its own binary (`cmd/live-wire`, code in `internal/wire`) and Railway service, so the clock never holds browser connections.

```
 live-stats tick (5 s)  ──► data-platform run ──answer carries the sheet──► clock
                                                                              │ POST /v1/sheet (private network, token)
                                                                              ▼
                                         browsers ◄── GET /v1/live/stream ── live wire (holds the night's last sheet,
                                                                              ▲   ▲   and each league's version)
                                                                              │   │ POST /v1/plays
 its answer names the games due ──► data-platform reads their plays ──what changed─┼──► clock
                                                                              │ POST /v1/league
 a look at a league ──► data-platform asks ESPN ──the version our copy is at──► flows
```

The sheet is the data-platform's, and so are its types: they come from that service's contract in [typestry](https://github.com/court-vision/typestry), in Go here and in TypeScript in the browser. A field the data-platform adds goes out once the clock and the wire run a build that knows it.

The writer's own answer is the push: the data-platform answers each live run with the night as the run left it (every game's newest score snapshot, every player's line), the clock hands that sheet to the wire after the run (`TriggerTask.Then`; the job never waits for the wire, and a newer sheet replaces one not yet sent), and the wire sends every open stream what changed. Nothing watches a table, and the wire polls nothing.

A stream (`GET /v1/live/stream?topics=`, public, read only: the same data the API serves) asks for one or more topics, comma separated:

| Topic | Events |
|---|---|
| `sheet` (also when none is named) | `snapshot`, `lines`, `final` |
| `plays` | `plays`, for every game |
| `plays:<game id>` | `plays`, for that game |
| `league:<id>` | `league` and `league_held`, for that fantasy league (`usr.leagues.id`) |

and gets:

| Event | When | Data |
|---|---|---|
| `snapshot` | on connect, and when the night changes (a new date, or a game or line gone) | the whole sheet: `game_date`, `written_at`, `games`, `lines` |
| `lines` | after a run that changed something | the same shape, only the games and lines that changed (whole) |
| `final` | a game whose status went to 3 on that run | the same shape, only that game |
| `plays` | after a read of a game's plays that found something new | one game's change (`PlaysChange`): `game_id`, `game_date`, `rev`, `final`, `plays` (new or corrected, whole), `gone` (the ones the NBA took back) |
| `league` | our copy of the league is at another version than the wire last heard | `LeagueAt`: `league_id`, `version` |
| `league_held` | on connect, for each league the stream follows whose version the wire holds | the same |

plus `retry: 2000` when it opens, a `: ping` comment every 20 s, and an end after about 10 minutes (Railway closes a request at 15), after which the browser reconnects on its own. A stream on the sheet starts again from a snapshot; one on plays gets none, and reads its games from the API again. Only the app's pages may open one (`LIVE_WIRE_ORIGINS`); a request with no `Origin` is served. A stream that falls 64 events behind is cut, and one address holds at most 24 streams (a tab has up to three). Nothing here needs a browser: `curl -N "$WIRE/v1/live/stream?topics=plays"` follows every game from a terminal.

**Plays.** A live-stats answer names the games whose plays are due (`data.plays_due`: those in play, and those just over until they have been read to the end). The clock's plays reader (`internal/jobs/plays.go`) then asks the data-platform for them (`POST /v1/internal/live-plays`), beside the 5 s tick rather than in it, so a slow read of the plays holds up no stat line: one call at a time, and an ask that waits is replaced by the next one, which names every game still due. No game on, no call. Its runs are those of the job `live-plays`. The answer is only what changed, each game under its next revision (`rev`), and goes to the wire in order. The wire keeps no plays: a subscriber reads the game from the API once (`GET /v1/games/{date}/{game_id}/plays`), lays each change over it by `play_id`, and reads it again when a `rev` was skipped and each time its stream comes up. No later event shows that a game's last change was missed, so the app also reads a game that has gone a minute without a push, until it has the end. The clock sends a change the wire did not get again, with the next plays or the next live run.

**Leagues.** Each look at a fantasy league (the `League` object, every ten seconds while somebody has it open) answers with the version our copy of it is at, and the flows send the wire a version it hasn't taken yet, and the same one again once a minute, for a wire that has started over. That is the whole message: the wire is public, so it carries a league's id and a number and nothing of the league, and the browser reads the league's pages from the API again. A version is a state, not a change, so none is queued: one that did not get through goes with the next look. `league` is news and `league_held` is not, except to a browser that knew another version, which has missed some. Without `LIVE_WIRE_URL` and `LIVE_WIRE_TOKEN` on `flows` nothing is sent, and the pages see a change when they next read by themselves.

| Wire variable | Default | Description |
|---|---|---|
| `LIVE_WIRE_TOKEN` | required | What the clock and the flows send with what they tell. |
| `PORT` | `8083` | Railway injects it. |
| `LIVE_WIRE_ORIGINS` | `https://www.courtvision.dev,https://courtvision.dev,http://localhost:3000` | Pages allowed to open a stream. |
| `LIVE_WIRE_MAX_STREAMS` / `LIVE_WIRE_MAX_PER_ADDR` | `2000` / `24` | Caps (503 / 429 past them, with `Retry-After`). Each tab a full wire turns away is logged as `wire_full`. |
| `LIVE_WIRE_BUFFER` | `64` | Events a stream may fall behind before it is cut. |
| `LIVE_WIRE_HEARTBEAT` / `LIVE_WIRE_STREAM_LIFE` | `20s` / `10m` | |
| `METRICS_URL`, `METRICS_TOKEN` | — | The metrics proxy ([moxie](https://github.com/court-vision/moxie)): its private URL, and its bearer. Without both, nothing is measured. |

The wire also serves `GET /health` and `GET /status` (streams, sheets taken, the held sheet, how many leagues' versions), and logs one `wire_published` line per sheet (`kind`, what changed, `finals`, `streams`, `bytes`, `lag_ms` from the sheet's newest write to its arrival) and one `wire_plays_published` per batch of plays (`changes`, `plays`, `sent`, `bytes`), and one `wire_league_published` per new version of a league (`league_id`, `copy_version`, `sent`). The clock and the flows log `live_wire_forward_failed` when a sheet, the plays or a league (`what`) do not get through, and `live_wire_answer_unread` when an answer can't be read.

**What it measures**, by [moxie's Go client](https://github.com/court-vision/moxie/tree/main/clients/go), which is in `cmd/notifier` too:

| Metric | One point for | Its value |
|---|---|---|
| `api.request` | each request, by route. A stream's counts as its first bytes go out | how long the answer took |
| `wire.push` | a sheet (`sheet`) or a game's plays (`plays`) that went to at least one stream | how old the change was: since the sheet's newest write, or since its latest play happened. A correction of an old play isn't one. A fantasy league's new version (`league`) has no value |
| `wire.stream` | a stream, as it ends, by the kinds of topics it was on (`sheet`, `plays`, `game`, `league`). The label `end` says why: `left`, `life`, `behind` or `closing` | how long it was open |

Railway: a service from this repo with `RAILWAY_DOCKERFILE_PATH=Dockerfile.live-wire`, `LIVE_WIRE_TOKEN` set, a public domain; on the clock's service and on `flows`, `LIVE_WIRE_URL` (the wire's private URL, `http://<service>.railway.internal:<port>`) and `LIVE_WIRE_TOKEN` (a reference to the wire's). Run it locally with `LIVE_WIRE_TOKEN=dev go run ./cmd/live-wire`.

## The notifier

`cmd/notifier` sends one notification to one user, for any service that asks, in any language. It is the one place that sends anything: it knows how to reach someone, and what an alert says stays with the service that knows what happened.

```
 a service that has something to say
     │  POST /v1/send (Authorization: Bearer NOTIFIER_TOKEN)
     ▼
 notifier ── the user's address, picks and devices ──► Postgres (a user that can touch nothing else)
     ├── push ──► Apple, Google, Mozilla, Microsoft ──► the phone
     └── email ─► Resend
```

- **The call** is `Notification` in, `Sent` out, in [`internal/notify/contract.go`](internal/notify/contract.go) and nowhere else. `go run ./cmd/notifier contract` prints the OpenAPI document that [Huma](https://huma.rocks) makes of those types, and CI publishes it to typestry as `notifier`, which writes the callers' types. Huma stays at v2.39 while the images build with Go 1.25: v2.40 needs 1.26.
- **How it goes** is `by`: `push`, `email`, `both`, or `pick`, the user's own choice for that `kind` of alert (the team's, else the account's, else the account's one choice for them all, else email). Switched off, nothing goes and the answer says so.
- **A push that no device takes goes by email**, so nothing is lost for want of a phone. By `both`, an email that fails is a failure whatever the push did.
- **To one device** (`device_id`) is for trying it, as the Account page's test does: that one gets the push or nothing goes, and the answer says which.
- **`GET /v1/push-key`** is the key that a browser subscribes with, made from `VAPID_PRIVATE_KEY`, so there is one setting and its two halves can't drift apart.
- **Asked again, it arrives once.** The service remembers each `key` for a day, in memory, and what of it went: a second ask gets what is missing. Callers share the keys, so each starts its own with its name (`moxie/...`). After a restart Resend still refuses a second email under the key, and a push replaces the first by its tag.
- **It never tries again by itself.** `502` (nothing could go out, or by `both` the email couldn't) and `503` (the user can't be looked up) are worth asking again with the same key. A `4xx` isn't.
- **With Postgres down** it still reaches the owners (`OPS_ALERT_USER_IDS`): it keeps their address, devices and picks, read as it starts and again on each send to them. `/health` answers `503` until it has read them once, so a build deployed while Postgres is down doesn't replace the one that knows them.
- **A device that is gone** (`404` or `410`) has its row deleted, and so has one whose endpoint isn't one of the browser vendors' push services, which is never posted to. Other failures are counted on the row.
- **No address and no endpoint is logged**, nor in an error it answers.
- **Each call is measured** as `api.request`: how long it took and what it was answered.

| Notifier variable | Default | Description |
|---|---|---|
| `NOTIFIER_TOKEN` | required | What a caller shows. |
| `DATABASE_URL` | required | The shared database, as the user that [`internal/notify/role.sql`](internal/notify/role.sql) makes. It connects for each send and keeps nothing open. |
| `RESEND_API_KEY` | required | Without it an email can't go, so the service doesn't start. |
| `VAPID_PRIVATE_KEY` | required | The key that signs the pushes: 32 bytes in base64url (`openssl rand 32 \| basenc --base64url \| tr -d =`). The devices subscribed with its public half, so with another key each has to turn push on again. |
| `OPS_ALERT_USER_IDS` | none | The owners, comma separated. |
| `NOTIFICATION_FROM_EMAIL` | `alerts@courtvision.dev` | |
| `VAPID_SUBJECT` | `https://www.courtvision.dev` | Whom a push service may write to about the pushes. |
| `METRICS_URL`, `METRICS_TOKEN` | — | The metrics proxy: its private URL, and its bearer. Without both, nothing is measured. |
| `PORT` | `8084` | Railway injects it. |

Railway: a service from this repo with `RAILWAY_DOCKERFILE_PATH=Dockerfile.notifier`, the variables above, health check `/health`, no public domain. Give it 45 seconds to drain, so a deploy doesn't cut off a send. Tests: `go test ./internal/notify/` plays the push services and Resend itself. `NOTIFIER_TEST_DATABASE_URL` adds the queries, run as the user that `role.sql` makes: it names a database that the backend's `migrations/make_database.sh` made, with a superuser, on a throwaway Postgres.

## The watcher

`cmd/watcher` asks every service once a minute whether it is up, and posts to a Discord channel when one isn't and when it is back. It took the place of Better Stack in December 2026, and it is the one loop we run beside the clock's (James, 2026-12-28: "This is exempt from my no loop / poll rule since it's essentially an external service"). It stands apart from what it watches: it posts to Discord by itself, not through the notifier or the metrics proxy, it needs no database, and what it knows is in memory.

- **Up** is a 2xx within ten seconds. Two misses in a row are news, and so are two good answers after that, so a deploy or a hiccup says nothing. What changes in one round is one message. A refusal's own words go with it when they are plain text: `🔴 clock is down: answered 503, nothing got done for 11 minutes`.
- **A message Discord didn't take** is sent again after the next round, with how old it is. Of one it refuses for good (`400`) the lines go one by one, and a line it still refuses goes without its reason, which is then in the log: no news is lost, and none waits behind it.
- **As it starts** it posts how many services it watches and who didn't answer. `/health` answers `503` until Discord has taken a message, so a build that can't tell anybody never replaces one that can. A webhook that is gone, or one that refuses everything, ends the process, and Railway's webhook for crashes tells the owners.
- **Who is up is measured too** (`service.up`): a point for each service as that changes, and one every ten minutes, with how long its health check took. The ops dashboard's map of the services goes by it. No rule is about a service that is down, since Discord hears first, and the watcher goes by nothing that comes of it: without the proxy it watches just the same. One rule is about the watcher: when no point came for two hours it no longer runs, and the morning email says so.
- **What it can't tell:** that Railway itself is down, since it runs there. https://status.railway.com has a Subscribe button for that.

| Variable (`watcher`) | Default | |
|---|---|---|
| `ALERT_WEBHOOK_URL` | required | The Discord webhook of a private channel. Who has it can post there: it is never logged. |
| `WATCH_SERVICES` | required | What to watch: `name=address`, one a line. A new service needs a line here and no merge. |
| `METRICS_URL`, `METRICS_TOKEN` | — | The metrics proxy: its private URL, and its bearer. Without both, nothing is measured. |
| `PORT` | `8086` | Railway injects it. |

Give a service that people reach from outside its public address (then Railway's edge is checked too), and any other its private one, as references: `moxie=http://${{moxie.RAILWAY_PRIVATE_DOMAIN}}:${{moxie.PORT}}/health`. For the clock and the flows ask `/working`: their `/health` answers for as long as the process runs. Leave out a service that sleeps when idle, since asking would keep it awake.

Railway: a service from this repo with `RAILWAY_DOCKERFILE_PATH=Dockerfile.watcher`, health check `/health`, restart policy always, no public domain.

## Durable flows on Restate

Restate runs the work that touches several services as durable flows: each step's result is
saved before the next line runs, and a flow that has to wait (until a pickup's time, say) holds a
timer in Restate. Postgres holds data, not events: no trigger or queue in it starts work. (The plan was Backboard
row `restate-flows`.) The flows are every scheduled pickup, every stream lane, everything a user asks Dime to do at
a time, every saved team's day (its daily actions, its lineup before the first tip and Dime's check-ins), the settings a
user saves, the game nights (the post-game work, the morning after it, the jobs that come round by the calendar and the
pricing engine's reruns), and the outside sources with what follows from them (late scratches, the news reader, and the
teams a change is about).

```
the desk ── POST /teams/{id}/pickups ──► backend (checks it, takes an id from the table's sequence)
                                            │  POST Pickups/{team}/take/send (idempotency-key): once Restate has it, it is scheduled
                                            ▼
                                         restate (Dockerfile.restate) ── calls ──► flows (cmd/flows)
                                                                                     │ step "write": POST backend /v1/internal/flows/pickups/{id}/write
                                                                                     │ then the time of its first attempt, to Pickup/{id}, whose timer is a delayed "fire" to itself
                                         ... at that time ...                        │ step "attempt": POST .../attempt
                                                                                     ▼ still pending: "fire" again at its retry time; ended: cleared
```

| Object | Key | Commands (the backend sends them, but for the ones that say otherwise) | What `fire`, its timer, does |
|---|---|---|---|
| `Pickups` ([`pickups.go`](internal/flows/pickups.go)) | a team's id | `take` (store a pickup and have it timed), `cancel` (call one off), in the order the team asked. A stored one's time waits in the same line | none |
| `Pickup` ([`pickup.go`](internal/flows/pickup.go)) | a pickup's id | none: a `Pickups` or a `Lane` sends it its time. `schedule` and `cancel` are from before `Pickups`, and go once nothing sends them | one attempt at the pickup |
| `Lane` ([`lane.go`](internal/flows/lane.go)) | a team's id | `take` (store a lane), `update` (pause, resume, stop, where its owner hears of it). `start` and `change` are the same from before them, and go once nothing sends them | the team's due decisions, all together; a switch is a pickup, whose own object is sent its time |
| `Ask` ([`ask.go`](internal/flows/ask.go)) | a team's id | `take` (store an ask), `call_off`, `look` (a check-in on the team ended: the asks waiting for it can go). `schedule` and `cancel` are the first two from before them, and go once nothing sends them | starts the team's asks that are due |
| `Checkin` ([`checkin.go`](internal/flows/checkin.go)) | one of Dime's check-ins (its id) | `run`: the whole check-in, in one step that is asked again when it breaks off | none |
| `Night` ([`night.go`](internal/flows/night.go)) | a game night's date | `state`, from the clock: every game final or not, and when box scores last went into the game log | none: every game final gives the night's `Plan` its time |
| `Plan` ([`plan.go`](internal/flows/plan.go)) | a kind of plan and its date (`night/2026-12-28`, `morning/2026-12-29`, `backfill/2026-12-20`) | `start`, from the data platform: run it from the beginning now, also once it has closed. Otherwise the flows send it its time | reads what there is to run, and has each pipeline run once those before it are done, until all are or the plan closes |
| `Pipeline` ([`plan.go`](internal/flows/plan.go)) | a plan's key and a pipeline (`night/2026-12-28/team_stats`) | none: its plan calls `run` | none: `run` has it run, waits and has it run again, for as long as the plan is open |
| `Queue` ([`plan.go`](internal/flows/plan.go)) | a kind of plan (`night`, `morning`, `backfill`) | none: a `Pipeline` calls `run` | none: `run` is one run of one pipeline, one at a time |
| `Calendar` ([`calendar.go`](internal/flows/calendar.go)) | a job: `day-turn`, `data-quality`, `preseason-market`, `playoffs`, `question-retention`, and the metrics proxy's `metrics-morning` (its email with the warnings nobody has heard of), `metrics-clean-up` (old points go) and `metrics-silence` (something may no longer run) | `look`: the job runs now | runs the job, and times the next; once `day-turn` is through, every `Timers` list is read |
| `Engine` ([`engine.go`](internal/flows/engine.go)) | `nba` | `poke` (unsigned), from the flows, and from the data platform when something is changed by hand | the pricing engine prices again, and the night's new prices are kept |
| `Source` ([`source.go`](internal/flows/source.go)) | an outside source: `availability`, `news`, `profiles`, `schedule` | `tick`, from the clock: its beat | reads the source, and passes on everything stored since the last answer |
| `NewsReader` ([`news_reader.go`](internal/flows/news_reader.go)) | `nba` | none: the news source's look sends it its time | a model reads the unread news |
| `LateScratch` ([`late_scratch.go`](internal/flows/late_scratch.go)) | a night and a player (`2026-12-25-1641705`) | none: a source's look tells it of the change | the swap it calls for, on every team that wants one |
| `Facts` ([`facts.go`](internal/flows/facts.go)) | none: it keeps nothing | none: a look tells it what came in (`take`) | none: it asks the backend whose teams that is about, and tells each |
| `Team` ([`team.go`](internal/flows/team.go)) | the id of a team somebody saved | `look` (it was added, or its check-in ended) | the backend does what is due on it (its daily actions, its lineup before the first tip, one of Dime's check-ins) and records what came in about its players |
| `Account` ([`account.go`](internal/flows/account.go)) | a user's id | `take`: settings, stored in one step, after which what they decide looks again. `save` is the same as it was before `take`, and goes | none |
| `League` ([`league.go`](internal/flows/league.go)) | the id of a fantasy league that somebody here has a team in | `open`: somebody has it open, until a time. `moved`: somebody here has made a move in it | asks ESPN whether the league has changed, and keeps our copy of it |
| `Timers` ([`timers.go`](internal/flows/timers.go)) | `rows` (the backend's), `game-nights` (the data platform's), `metrics` (the metrics proxy's) | none: `restore` is called by this service when it starts, or by hand | reads every timer the rows call for and sends each object its time |

One handler runs at a time per key. So a team's pickups are stored and called off in the order they were asked for, its lanes
and its asks too, and a lane's change or an ask's cancel also waits for a running attempt. A lane stopped, or an ask called
off, before it was stored is stored first and then ended: its timer comes behind that command, also when it is due at once. Calling a pickup off doesn't wait for an attempt at it, which runs
under the pickup's own key: the backend then answers `in_progress`, and the attempt goes on. But one called off before it
was stored is never made: its time goes to the pickup through the team's line too, behind that cancel. The steps are the backend's
and the data platform's routes (`/v1/internal/flows/...`, pipeline token): every business outcome is a 200
answer that says when the object is due next, so a step is tried again only when the call itself failed: a
command's until it is answered. A timer's look is one call: one that fails (the backend down, or refusing the call) is
timed again for later, 30 seconds out and doubling to five minutes, for as long as it keeps failing, so the
object is free for a command the moment a call ends and never loses its timer; the first attempt the
backend answers settles a pickup past its deadline. The object's state shows `missed` (failed looks in a
row) and `due_at` meanwhile, and each miss logs an error.

**A pickup, a stream lane, an ask or a save of settings is there once Restate has its command.** From then on it will be stored and
done, whatever goes down in between, and a change to one (a stop, a cancel) the same, so the backend says yes to the person then, and
waits two seconds more only to show a refusal while they are still looking. A command's step is therefore never given up on, not even when the backend refuses the call (`toTheEnd` in
[`command.go`](internal/flows/command.go)): after a minute each further try is a run of `scheduled-pickups`, `stream-lanes`,
`dime-asks` or `settings`, so James hears of it, and again once one gets there. Until then what the same team (for settings, the same user) asked for next waits behind it. What
the write refuses (that player is scheduled already, that spot is streamed already) the backend keeps, as a failed pickup or an
ended lane, and the pickup's owner is told. A second client that asks for the same player, or for a lane on the same spot, sends
the same idempotency key, so Restate itself says at once that it knows the command, also while the first isn't stored yet. It
knows such a key for five minutes after the command is done, and by then the row has changed the next one.

Settings have one thing of their own: a desk works out the next save from what is stored, so a save has to be in force when the
backend answers. With no answer after the two seconds it runs the step itself. Each save is stored once, under the time it was asked
for, so the flow's step then finds it done, and has the same teams look again.

**What the timers are is written in the database.** Each time the service starts, once Restate lists it, it
calls `Timers/rows/restore`: the backend lists every pending pickup, active lane and waiting ask with its
time (`/v1/internal/flows/timers`), and each object is sent its own, which it keeps unless it already holds
one as soon. `Timers/game-nights/restore` does the same with the data platform's list (its route of the same
path): every night's and morning's plan and every calendar job that has a time; and `Timers/metrics/restore` with the metrics proxy's
(`/v1/timers`), its jobs. All are read again each day once the day has turned,
by the calendar's `day-turn`, so a row stored outside the flows, moved by hand, whose word was lost, or lost with
Restate's storage is timed again within a day. Calling `Timers` / `rows` (or `game-nights`, `metrics`) / `restore` in Restate's UI does it at once.

**When this service is down**, Restate keeps what comes due and tries again until it is back, at most 30
seconds apart (`persistent` in [`objects.go`](internal/flows/objects.go)). Restate's own rule would give up
after about an hour and park the call, and a parked call holds its key: everything after it for that team
would wait until someone resumed it by hand.

The flows service holds nothing between calls and polls nothing. At startup it registers itself
with Restate's admin API (once; retried for three minutes until Restate lists this build's
handlers, since during a deploy the address can still reach the old container). If Restate never
lists it, the process exits with an error and Railway starts it again.

| Variable (flows) | Default | |
|---|---|---|
| `BACKEND_INTERNAL_URL` | required | The backend's private URL (`http://${{api.RAILWAY_PRIVATE_DOMAIN}}:${{api.PORT}}`). |
| `PIPELINE_API_TOKEN` | required | The bearer the step routes take (a reference to the api's). |
| `DATA_PLATFORM_URL` | required | The data platform's private URL (`http://data-platform:8001`): the looks. |
| `FEATURES_SERVER_ENDPOINT` | required | The features service's private URL (the pricing engine), as the backend has it. |
| `FEATURES_TOKEN` | required | Its bearer, as the backend has it. |
| `METRICS_URL`, `METRICS_TOKEN` | required | The metrics proxy (the repo [moxie](https://github.com/court-vision/moxie)), which has no clock of its own: its private URL, and its bearer. The calendar runs its jobs, it hears how every job went, and `POST /hardware` has this service measure what it takes. |
| `LEAGUES_IN_FLOWS` | `false` | `true`: `League` is served (see **The leagues**). |
| `LIVE_WIRE_URL`, `LIVE_WIRE_TOKEN` | — | The live wire's private URL and a reference to its token: it tells the open pages when a league has changed. Without both, they aren't told, and `live_wire_off` is logged as the service starts. |
| `RESTATE_ADMIN_URL` | — | Restate's admin API (`http://${{restate.RAILWAY_PRIVATE_DOMAIN}}:9070`). Unset: no registration. |
| `RESTATE_INGRESS_URL` | the admin API's host, port 8080 | Restate's ingress, where it asks for the timers to be restored. |
| `FLOWS_SELF_URL` | `http://$RAILWAY_PRIVATE_DOMAIN:$PORT` | This service, as Restate reaches it. |
| `RESTATE_IDENTITY_KEYS` | required | Restate's request identity public key (`publickeyv1_...`; comma-separated while a key rotates): only requests Restate signed are served (anything else gets a 401 before a handler runs; `/health` and `/working` stay open). `off` serves any caller, with a warning at startup: for a local run only. |
| `PORT` | `9080` | |

Restate signs what it sends with an ed25519 key that its image makes on the first boot, on its volume
(`/restate-data/identity/request-identity.pem`, by `restate/keygen` from `restate/entrypoint.sh`), so the
private key never leaves Restate's container. Restate logs the public half at startup (`Loaded request
identity key`, `kid: publickeyv1_...`): that goes in flows' `RESTATE_IDENTITY_KEYS`. A new volume makes a new
key, and flows refuses Restate until its kid is set. To rotate: delete the file, restart Restate, and set
the new kid on flows beside the old one; then drop the old one.

Who can do what on the private network. Restate has no authentication of its own on its ingress or
its admin API (by design: its docs leave that to the network), and Railway's private network reaches
every service in the project. So the checks are ours:

- A command (a team's `take`, a night's `state`, a source's `tick`, a plan's `start`) runs only when the backend, the
  data platform or the clock signed it: the `x-cv-command` header is `v1=` and the HMAC-SHA256, under the pipeline token, of
  `{Object}/{key}/{handler}`, a newline and the body as sent (`internal/ingress`). Anything else is
  a terminal 401 before any step, so a service without the token can't reach the step routes through flows.
  What the flows send each other (`fire`, `time`, `drop`, `changed`, `hear`, `take`) is private to Restate. `Timers`' `restore` and
  `Engine`'s `poke` are open: all the first can do is set the timers to what the database says, and all the second
  can do is have the engine price from it.
- flows serves only what Restate signed (request identity, above), so a call that skips Restate can't
  run a handler either.
- The admin API (9070: registering deployments, the UI, the object state) has no credential. A peer
  that reaches it can read the objects' state (ids, times) and the messages they were sent, and
  re-register or remove the deployment, which stops every flow; it can't sign a command or call the backend's step
  routes, so it can't move a roster. It has no public domain; keeping it that way, and the project's
  services our own, is the boundary.

An operator who cancels a running `fire` in Restate's UI stops that object's only timer: it
shows `stopped: true` and no `due_at`, and the rows stay as they are in the backend. A cancel or any other
command from the desk still works on it. Its timer comes back when `Timers/rows/restore` is called
(`Timers/game-nights/restore` for a job of the calendar, a league, or a plan that was stopped before its pipelines ran, `Timers/metrics/restore`
for the metrics proxy's jobs), which the next deploy of this service does by itself, and so does the next turn of the day (`Calendar/day-turn`), so to call a pickup off, cancel it on the desk.

Deploys: an invocation can outlive a deploy (a pickup's write is tried until it is answered), and Restate retries it
at the same address, so it replays its journal on the new build. It has to come to the same steps there, in the same
order. So a change to what a handler that is live does is a new handler under a new name, with the old one kept until
nothing in flight uses it: another step, order, name or input, a step taken under another condition, a return before
one, or another function that serves the name. Such a pull request goes in at any hour. Where nothing can be in flight
for long, the handler may be changed in place instead, and that pull request waits: not from 3 to 7 AM ET, nor in the
hour before the first tip-off, and look in Restate's UI for calls that are running or trying again.
`internal/flows/testdata/journal.txt` lists each handler's steps and the function that serves it, and a test fails when
the code has others. It doesn't see a condition or a return that changed: that is for you to notice.
`LEAGUES_IN_FLOWS` decides which times of a list are sent on, so a `Timers/game-nights/fire` that the deploy flipping it
stops in the few milliseconds between its answer and its sends no longer matches its journal either. Restate then shows
it failing with RT0016 again and again: kill it there. The list is asked for again as this service starts.
To go back to a build from before one of the metrics proxy's jobs, first kill its waiting `fire`, such as that of
`Calendar/metrics-silence`: that build would ask the data platform for it, which refuses, again and again.

The messages: what a command and a step take and answer, the outcomes, and the names and routes both
services use are the backend's contract, and the data platform's for the game nights and the sources. Their own models are the
source; the type registry ([court-vision/typestry](https://github.com/court-vision/typestry), whose README has the
rules for a change) generates the Go packages this service imports,
`github.com/court-vision/typestry/go/backend` and `go/dataplatform`, pinned in `go.mod` to a commit:

```bash
go get github.com/court-vision/typestry/go@<commit> && go mod tidy
```

Railway: `restate` from this repo with `RAILWAY_DOCKERFILE_PATH=Dockerfile.restate`, a volume at
`/restate-data`, `PORT=9070` (so Railway's health check reads the admin API's `/health`), no public
domain (its UI is the admin port, 9070, reached over the private network). The node advertises
127.0.0.1 (in the Dockerfile): on a first boot it provisions the cluster through its own address,
and the private domain resolves only once a deployment is up. If the flows service starts while
Restate is down, it exits after its three minutes of registering and Railway restarts it (a
registration is kept on Restate's volume, so this is only a first-boot or lost-volume matter). `flows` with
`RAILWAY_DOCKERFILE_PATH=Dockerfile.flows`, the variables above, health check `/health`, no public
domain. The backend's `RESTATE_INGRESS_URL` (`http://${{restate.RAILWAY_PRIVATE_DOMAIN}}:8080`) is
where it sends the commands; without it in production it refuses them.

Locally: `go test ./internal/flows/` runs the unit tests; with `RESTATE_SERVER_BIN` set to a
`restate-server` binary (the npm package `@restatedev/restate-server-linux-x64`, as CI fetches it)
it also runs the objects end to end against a fake backend, data platform and engine.

### The game nights

```
 live-stats answer (data.night) ──► clock ── state ──► Night/{date} ── every game is final: a time ──► Plan/night/{date}
                                                        │                                                 │ (Plans, below)
                                                        │ a final box score is in the game log            │ the game logs are stored
                                                        ▼                                                 ▼
    the sources' looks, and what is ─── poke ──►  Engine/nba  ◄───────────────── poke ─────────────────────
    changed by hand (data platform)                 │  ▲
                                                    │  └── poke ── Calendar/day-turn, 3 AM ET ── a time ──► Plan/morning/{date}
                                                    ▼
                               features /v1/rerun, then the data platform's /v1/internal/night-prices
```

A **look**, as the calendar's jobs and the sources have, is one call that does one thing. Its answer says what it did,
when the object looks next (nothing, once it is done), whether what the pricing engine reads has moved, and the times it
sets for other objects. The data platform decides all of that from its own tables, and the object keeps the time. A call
that fails is the usual miss, 30 seconds out and doubling.

- **The night's state** goes from the clock to `Night/{date}/state` whenever it reads differently from the last
  one Restate took: signed, and off the live-stats job's path. One that didn't get through is kept
  and sent again until it does. It is a state, not a change: a clock that starts anew sends it once more and nothing happens,
  since a night keeps what it was told (`final`, `lines_at`). It runs nothing itself: its last final gives the night's plan
  its time.
- **Pokes of the engine** that come within about two seconds are one run, and one that comes during a run sets
  another. A run the engine doesn't answer is timed again. When it published new prices, the same run has the data
  platform keep the night's: three tries, after which the failure is logged and the rerun stands, and never before
  `rest_until`, which that answer sets and the object keeps.
- **Every run is measured** (`job.run`) under the job's name, as the
  clock's are: `post-game` (each call for a night's plan or a backfill), `daily-rankings` (each for a
  morning's), a calendar job's own name, `engine-rerun`,
  `night-prices`, and for the teams `scheduled-pickups`, `stream-lanes`, `dime-asks`, `settings`, `team-looks`, `came-in` (Facts) and
  `dime-checkins` (each check-in's run). Each call is a run, so one night is several of `post-game`. The last two are the
  exception: one run, with how it ended, however often the backend was asked. A run that is ok means that the look was
  answered; a pipeline that failed inside it
  is the data platform's to alert on.
- **A check-in** is started by a look at its team (`Team`, `Ask`, or the person), which claims it in the backend and
  hands it over. The run takes a minute or so, 6 at most. When the backend stops in the middle of it, it is asked again
  for up to 20 minutes, and the backend runs it a second time, told what the first had done. When this service stops,
  the backend goes on, and the call that comes again waits for its end.
- **A call may be long**: 10 minutes for a calendar job, 30 for a pipeline of a plan. One cut off by a deploy of this
  service is asked for again by the new build, and the data platform answers that it is running.

### Plans: a night's and a morning's pipelines

```
 a time ──► Plan/night/2026-12-28 ── read ──► data platform  POST .../plans/night/2026-12-28/read   (what each needs)
                 │  each, once those before it are done
                 ▼
            Pipeline/night/2026-12-28/{name} ── its turn ──► Queue/night ── run ──► POST .../plans/night/2026-12-28/run
                 ▲                                                                    │
                 └── done · not_ready (until 2:15) · failed · busy ◄──────────────────┘
```

A night's plan gets its time from its last final box score, and in case that never comes an hour after its games should
have ended. A morning's gets it as the fantasy day turns. The data platform lists both, so they are read back like every
other time. A **backfill** is a past night run again because somebody asked (the Data page's Night button): a plan of its
own, `backfill/2026-12-20`, which the data platform starts with a signed `start`. It may be started as often as it is
wanted, and one that comes while it is under way runs it once more after that (several that wait together get one run
between them).

The data platform says what each pipeline needs and how a run went, in one of four words. The rest is here, and no
pipeline is named here: the order, the waiting, how long after a failure one is run again, when that stops.

- **The timers are Restate's.** Each pipeline that waits is a call that sleeps until its next run, so nothing works out
  what is due next, and one that fails for hours holds up only what comes after it.
- **When one is run again** is in one place, `Waits` in `plan.go`: 15 minutes after a failure or a source that isn't
  ready (or when the answer says it will be, or as long as its step gives), 2 minutes when another run was going, and 30
  seconds, doubling to 5 minutes, when nobody answered.
- **A plan closes** when all are done, or once nothing would be run again before its closing time. A step whose earlier
  one never got done isn't run, unless it says from when it goes ahead without. A plan that is read late runs each once. Nothing is
  run a second time after the closing time, also when its turn in the `Queue` comes later or this service was down until then.
- **What to look at**: the object's state `pipelines` in Restate's UI has what each came to, or when it is run next. The
  metric `plan.closed` alerts when a plan closed without one of them: a night at once, a morning or a backfill in the daily email.
- **To stop one**, cancel its invocation once its pipelines run: a `Plan`'s takes them with it, and it stays stopped, whatever
  times are sent to it later. It reports nothing, so what it hadn't run is yours to run from the Data page. One cancelled before
  that, while it waits for its time or is read, is started by the next time it is sent. A `Pipeline`'s counts as a failure of
  that one.

### The outside sources

```
 clock ── tick ──► Source/{availability, news, profiles, schedule} ── a look, with the mark ──► data platform
 (every 2 min, 5 min,        │                                      POST /v1/internal/flows/sources/{source}/look
  a day, a week)             │ what was stored since the mark, whoever stored it
                             ├── the engine reads it ───────► Engine/nba
                             ├── a verdict for tonight ─────► LateScratch/{night}-{player} ──► backend .../late-scratches/answer
                             ├── verdicts, news, the schedule moved ──► Facts ── whose? ─────► backend .../flows/facts
                             │                                            └──► Team/{id} ────► backend .../teams/{id}/look
                             ├── news to read ──────────────► NewsReader/nba ── its claims ──► Source/availability looks
                             └── the schedule moved ────────► Plan (the nights' times)

 the desk ── settings ──► backend ── take ──► Account/{user} ──► backend .../accounts/{user}/write, then Team
```

A source can't tell us when it changes, so the clock has a beat for each, and that is all it does about them. The
**look** has the data platform read whichever feed is due and store it, and answers with everything that was stored
since the object's **mark**, also by another run (live stats, a news claim, a run by hand). So a change is passed on from
one place, nothing has to watch a table to notice it, and an answer that gets lost loses nothing: the mark is the
data platform's own words, the object keeps it unread, and only an answer moves it.

- **Beats behind a long look** are one look after it. A look that isn't answered is tried again two minutes out,
  doubling to 15, or at the next beat. Restate keeps the journals of these calls for three hours (a day for the others):
  there are about two thousand a day, and the data platform has a row for each run.
- **A late scratch** keeps the newest change of its player and night. Which changes were answered, on which teams, is in
  the backend's tables, so one told twice is answered once. When a team couldn't be answered yet, the same change is
  asked for again at the time the answer gives; otherwise the object is cleared.
- **What a team has heard** is kept until a look that carried it was answered; what comes in during a look is for the next.
- **Whose team it is about** is the backend's to say: the data platform knows no team of anybody's, and says only which
  verdicts changed, which news came in and whether the schedule moved. `Facts` asks for up to two hours, then says so in its
  log and its report.
- **A team's day** is its own: `Team` gets the time its daily actions or its lineup are due, does them in one look, and one
  team that is slow or fails holds up no other. Every team's time is in the backend's list (`Timers/rows`), read at startup
  and as each day turns. (`Calendar/pre-game` was one job for every team, in the data platform. A timer it still holds runs
  out there.)
- **A save** (`Account`) is a command like the others, tried until it is stored. Then each object whose time the settings decide
  hears it.
- **Measured** as the jobs they were: `availability`, `news`, `player-profiles`, `schedule-sync`, `news-claims`,
  `late-scratch`, `came-in`, and `team-looks` (a look at a team).

### The leagues

```
 somebody opens a team's page ──► backend ── open, good for 6 min ──► League/{id} ── a look, with the mark ──► data platform
                                  (once a minute while they do)           │           POST /v1/internal/flows/leagues/{league}/look
                                  (a move made here: once ESPN has it) ───┤
                                                                          ├─ again in 10 s, or in 15 min once nobody has it open
                                                                          └─ a new version of our copy ──► live wire ──► the open pages
```

ESPN can't tell us when a league changes, so each league that somebody here has a team in is asked about on a beat of its
own. The data platform asks ESPN whether anything has changed since its last read (nearly always no: an empty answer),
stores what has in our one copy of the league (`league.league_copies`), and says when to ask again. How often is its to
decide; the object holds the timer, its own notes on the last check of the copy (the mark), until when somebody has the
league open, and from when on ESPN's answers have the last move made here.

- **A page draws from the copy** only when it was checked in the last seconds. The first page after a while reads ESPN
  itself, and its word that the league is open has the copy ready for the next one.
- **A move made here** (`moved`) has the league looked at two and a half seconds later, when ESPN's answers are sure to have it,
  in place of the look that was timed. Until that look the league's pages read ESPN themselves, so a word that is lost costs
  them nothing but time.
- **The pages that show it** hear of a new version of the copy from the live wire (see **The live wire**), and read the
  league again. Handing it over is part of the look's one call and no step of the handler's.
- **A league that nobody has opened yet** gets its first time from the list that is read when this service starts and once
  each day has turned (`Timers/game-nights`).
- **Not measured** as runs of a job: an open league is asked about six times a minute. The data platform logs each league
  it can't read.
- **On and off**: `LEAGUES_IN_FLOWS=true` on `flows`, and nothing on any other service. Off, the times are left out, the
  backend's word is refused (it says it again a minute later), and Home reads ESPN itself.

## Logging

Structured JSON by default (`LOG_JSON=true`). Every line carries `service=<the service>` (`clock` here), a `component` (`scheduler`, `pipeline-client`, `http-server`) and, for job output, `job=<name>`.

Every run of a job, the clock's and the flows', generates a UUID `correlation_id`. It is sent to the other service as `X-Correlation-ID`, where it appears on the matching `http_request` log line, and it is in the run's point. One of Dime's check-ins is one run however often it is asked, so all of its calls are sent with the same id. In the clock it is attached to the pipeline-client lines too (retries included) and to `trigger_succeeded`. To follow a failure across services: take the request's id from the run on the dashboard's timeline, find it here on the `run_failed` line, which has what the error said, and grep for it in the other service's logs.

```json
{"level":"info","service":"clock","component":"scheduler","job":"live-stats","time":"2026-11-01T02:15:00Z","message":"job_started"}
{"level":"info","service":"clock","component":"pipeline-client","correlation_id":"6f0c2b1e-4d1a-4c3b-9a7e-2f8d5c1b0a94","endpoint":"/v1/internal/pipelines/live-stats","status_code":200,"attempts":1,"duration":"245ms","time":"2026-11-01T02:15:00Z","message":"endpoint triggered successfully"}
{"level":"info","service":"clock","job":"live-stats","correlation_id":"6f0c2b1e-4d1a-4c3b-9a7e-2f8d5c1b0a94","attempts":1,"status_code":200,"duration":"245ms","time":"2026-11-01T02:15:00Z","message":"trigger_succeeded"}
```

Set `LOG_JSON=false` for a human-readable console writer during local development.
