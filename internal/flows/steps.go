package flows

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"gofer/internal/pipeline"
	"gofer/internal/reporter"

	"github.com/court-vision/typestry/go/backend"
	"github.com/google/uuid"
	restate "github.com/restatedev/sdk-go"
)

// How long a step's one call may take.
const (
	quickTimeout   = 30 * time.Second // a write to the database, or a read of it
	attemptTimeout = time.Minute      // an attempt reads ESPN's board, sends the write and reads the board again
	decideTimeout  = 4 * time.Minute  // a team's decisions read its board and pool, plan the week and store the switches
	runTimeout     = 2 * time.Minute  // starting asks: each check-in is claimed and begun, not waited for
	sweepTimeout   = 90 * time.Second // the daily sweep of old question texts, one update
	metricsTimeout = 90 * time.Second // a job of the metrics proxy: an email it may wait for, or old points dropped

	nightTimeout    = 10 * time.Minute // a look at a night runs one post-game pipeline
	readTimeout     = time.Minute      // what a night has to run, which may ask the NBA's scoreboard whether it is over
	planTimeout     = 30 * time.Minute // one pipeline of a plan: the longest, a refit of the model, may take 20 minutes
	calendarTimeout = 10 * time.Minute // a look at a job of the calendar runs it
	morningTimeout  = 17 * time.Minute // a look at a morning runs one of its steps: the analyst's may take 15 minutes
	pricesTimeout   = 10 * time.Second // keeping the night's prices: the engine's next rerun waits for it
	sourceTimeout   = 5 * time.Minute  // a read of an outside source, its slowest (sourceRuns has each one's own)
	newsTimeout     = 4 * time.Minute  // a read of the feeds; the news reader's run, a few requests to an outside model
	scratchTimeout  = 9 * time.Minute  // a late scratch reads, and may write, the board of every team that wants it
	teamTimeout     = 6 * time.Minute  // a look at a team: its daily actions and its lineup, each of which reads and writes ESPN's board
	checkinTimeout  = 8 * time.Minute  // a check-in: the backend's own limit is 6 minutes, and a second call waits for the first
	checkinPatience = 20 * time.Minute // how long a check-in is asked again: a little past when the backend counts it as dead
	leagueTimeout   = 2 * time.Minute  // a look at a league: half a second as a rule, unless ESPN keeps us waiting
)

// client calls one of the services the flows drive: its step routes (POST, at the
// contract's paths), with a token. A step is one call: the object journals its answer,
// so a replay never calls again, and a failed call is retried by Restate under the
// step's retry options, or timed again for later by the object.
type client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client

	reports *reporter.Reporter // nil: its calls aren't measured
	job     string             // the job a call is reported as ("": it isn't)
	clocks  bool               // the call is what a clock's beat asked for, so its success is the flows' working (Services.LastRead)
	again   bool               // a call that fails is asked again, and isn't a run of the job: how the step ended is (toItsEnd)
	request string             // the id its calls are sent with, all of them (toItsEnd; "": each has its own)
}

func newClient(baseURL, token string, reports *reporter.Reporter) client {
	return client{BaseURL: strings.TrimRight(baseURL, "/"), Token: token, HTTP: &http.Client{}, reports: reports}
}

// as is the client for a call that is a run of a job, which is measured as the clock's
// are (reporter: several failed in a row alert). A run is noted as its call ends, and
// nothing waits for that. It isn't journaled, so a replay, which makes no call, notes nothing.
func (c client) as(job string) client {
	c.job = job
	return c
}

// onTheClock is as for a job that a clock's beat sets off. The clock only hands it over, so
// that it was done is known here (Services.LastRead).
func (c client) onTheClock(job string) client {
	c = c.as(job)
	c.clocks = true
	return c
}

// toItsEnd is as for a job whose run is the whole step, however often it is asked. Calls a
// second apart would each count as a run that failed, so that a backend that takes ten
// seconds to come back would alert about what heals by itself. Only the call that is
// answered is reported here, and ended tells of a step that ended without one. All of its
// calls go out as the one request, so its run says what to look for however it ended.
func (c client) toItsEnd(job, request string) client {
	c = c.as(job)
	c.again, c.request = true, request
	return c
}

// asOneRequest is the id for all calls of an invocation, by Restate's id of it, so that a replay comes to it again.
func asOneRequest(invocation string) string {
	return uuid.NewSHA1(uuid.Nil, []byte(invocation)).String()
}

// post sends one step and reads the answer in its envelope.
func post[A any](ctx context.Context, c client, limit time.Duration, route string, body any) (A, error) {
	var none A
	var envelope struct {
		Data *A `json:"data"`
	}
	_, err := c.send(ctx, limit, route, body, func(raw []byte) error {
		if err := json.Unmarshal(raw, &envelope); err != nil || envelope.Data == nil {
			return fmt.Errorf("unreadable answer: %.300s", raw)
		}
		return nil
	})
	if err != nil {
		return none, err
	}
	return *envelope.Data, nil
}

// send makes the call, reports it if it is a job's, and returns the answer as it
// came. read (nil: any answer will do) makes sense of the answer first: one it can't
// is a call that failed, in the report as well. A refusal the route made (a 4xx other than 408/429: a bad token, a body
// it can't read) is terminal, since sending it again changes nothing; anything
// else is an error for Restate to retry.
func (c client) send(ctx context.Context, limit time.Duration, route string, body any, read func([]byte) error) ([]byte, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, restate.ToTerminalError(err)
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+route, bytes.NewReader(payload))
	if err != nil {
		return nil, restate.ToTerminalError(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.Token)
	request := cmp.Or(c.request, uuid.NewString())
	req.Header.Set(pipeline.CorrelationHeader, request) // which the other side logs
	start := time.Now()
	status, raw, err := c.do(req)
	if err != nil {
		err = fmt.Errorf("%s: %w", route, err)
	} else if status >= 400 {
		err = fmt.Errorf("%s: %d %s", route, status, strings.TrimSpace(string(raw[:min(len(raw), 300)])))
	} else if read != nil {
		if err = read(raw); err != nil {
			err = fmt.Errorf("%s: %w", route, err)
		}
	}
	if err == nil || !c.again {
		c.report(reporter.Run{At: start, Request: request, Status: status, Answer: string(raw), Err: err})
	}
	if err != nil {
		if status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests {
			return nil, restate.ToTerminalError(err, restate.WithErrorCode(restate.Code(status)))
		}
		return nil, err
	}
	return raw, nil
}

func (c client) do(req *http.Request) (int, []byte, error) {
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return 0, nil, fmt.Errorf("the answer (%d) broke off: %w", resp.StatusCode, err)
	}
	return resp.StatusCode, raw, nil
}

// ended reports how a step went whose calls aren't reported as they are sent. An error is one that
// was refused, or asked for as long as it may be.
func (c client) ended(start time.Time, err error) {
	status := 0
	if refused := restate.AsTerminalError(err); refused != nil && refused.Code() >= 400 && refused.Code() < 500 {
		status = int(refused.Code())
	}
	c.report(reporter.Run{At: start, Request: c.request, Status: status, Err: err})
}

func (c client) report(run reporter.Run) {
	if c.reports == nil || c.job == "" {
		return
	}
	run.Job, run.Took, run.Tries, run.FromClock = c.job, time.Since(run.At), 1, c.clocks
	c.reports.Report(run)
}

// Backend is the backend's step routes, with the pipeline token.
type Backend struct{ client }

// NewBackend returns a client. Each call has its own time limit (above). reports,
// when not nil, hears of the calls that are a job's run.
func NewBackend(baseURL, token string, reports *reporter.Reporter) *Backend {
	return &Backend{newClient(baseURL, token, reports)}
}

// WritePickup stores the checked row under its id (an upsert).
func (b *Backend) WritePickup(ctx context.Context, pickupID string, cmd backend.SchedulePickup) (backend.PickupAnswer, error) {
	return post[backend.PickupAnswer](ctx, b.client, quickTimeout, backend.WritePickupPath(pickupID), cmd)
}

// What a command's tries count as once it is late (tried), and the looks at the same rows.
const (
	pickupsJob  = "scheduled-pickups"
	lanesJob    = "stream-lanes"
	asksJob     = "dime-asks"
	settingsJob = "settings"
)

// tried says how a try at a command's step went, once the command has gone unanswered for longer than
// commandQuiet: a run of its job. The try that gets there counts too, so that the alert ends with it.
func (b *Backend) tried(job string, first, at time.Time, err error) {
	if at.Sub(first) > commandQuiet {
		b.as(job).ended(at, err)
	}
}

// CancelPickup cancels the row, if it is the team's and pending.
func (b *Backend) CancelPickup(ctx context.Context, pickupID string, cmd backend.CancelPickup) (backend.PickupAnswer, error) {
	return post[backend.PickupAnswer](ctx, b.client, quickTimeout, backend.CancelPickupPath(pickupID), cmd)
}

// AttemptPickup makes one attempt at the row, if it is due.
func (b *Backend) AttemptPickup(ctx context.Context, pickupID string) (backend.PickupAnswer, error) {
	return post[backend.PickupAnswer](ctx, b.as(pickupsJob), attemptTimeout, backend.AttemptPickupPath(pickupID), struct{}{})
}

// WriteLane stores the checked lane under its id (an upsert).
func (b *Backend) WriteLane(ctx context.Context, teamID string, cmd backend.TakeLane) (backend.LaneAnswer, error) {
	return post[backend.LaneAnswer](ctx, b.client, quickTimeout, backend.WriteLanePath(teamID), cmd)
}

// UpdateLane pauses, resumes or stops a lane, or changes where its owner hears of it.
func (b *Backend) UpdateLane(ctx context.Context, teamID string, cmd backend.UpdateLane) (backend.LaneAnswer, error) {
	return post[backend.LaneAnswer](ctx, b.client, quickTimeout, backend.UpdateLanePath(teamID), cmd)
}

// StartLane is WriteLane for a command from before TakeLane.
func (b *Backend) StartLane(ctx context.Context, teamID string, cmd backend.StartLane) (backend.LaneAnswer, error) {
	return post[backend.LaneAnswer](ctx, b.client, quickTimeout, backend.StartLanePath(teamID), cmd)
}

// ChangeLane is UpdateLane for a command from before it.
func (b *Backend) ChangeLane(ctx context.Context, teamID string, cmd backend.ChangeLane) (backend.LaneAnswer, error) {
	return post[backend.LaneAnswer](ctx, b.client, quickTimeout, backend.ChangeLanePath(teamID), cmd)
}

// DecideLanes makes the team's due decisions.
func (b *Backend) DecideLanes(ctx context.Context, teamID string) (backend.LaneAnswer, error) {
	return post[backend.LaneAnswer](ctx, b.as(lanesJob), decideTimeout, backend.DecideLanesPath(teamID), struct{}{})
}

// WriteAsk stores the checked ask under its id (an upsert).
func (b *Backend) WriteAsk(ctx context.Context, teamID string, cmd backend.TakeAsk) (backend.AskAnswer, error) {
	return post[backend.AskAnswer](ctx, b.client, quickTimeout, backend.WriteAskPath(teamID), cmd)
}

// StoreAsk is WriteAsk for a command from before TakeAsk.
func (b *Backend) StoreAsk(ctx context.Context, teamID string, cmd backend.ScheduleAsk) (backend.AskAnswer, error) {
	return post[backend.AskAnswer](ctx, b.client, quickTimeout, backend.StoreAskPath(teamID), cmd)
}

// CancelAsk calls an ask off, if it is the team's and hasn't run.
func (b *Backend) CancelAsk(ctx context.Context, teamID string, cmd backend.CancelAsk) (backend.AskAnswer, error) {
	return post[backend.AskAnswer](ctx, b.client, quickTimeout, backend.CancelAskPath(teamID), cmd)
}

// RunAsks starts the team's asks that are due.
func (b *Backend) RunAsks(ctx context.Context, teamID string) (backend.AskAnswer, error) {
	return post[backend.AskAnswer](ctx, b.as(asksJob), runTimeout, backend.RunAsksPath(teamID), struct{}{})
}

// ReadTimers lists every timer the rows call for.
func (b *Backend) ReadTimers(ctx context.Context) (backend.Timers, error) {
	return post[backend.Timers](ctx, b.client, quickTimeout, backend.ReadTimersPath(), struct{}{})
}

// AnswerLateScratch makes, or suggests, the swap a changed verdict calls for.
func (b *Backend) AnswerLateScratch(ctx context.Context, change backend.ScratchedPlayer) (backend.ScratchAnswer, error) {
	return post[backend.ScratchAnswer](ctx, b.as("late-scratch"), scratchTimeout, backend.AnswerLateScratchPath(), change)
}

// LookAtTeam does what is due on a team (its daily actions, its lineup, one of Dime's
// check-ins) and records what it heard.
func (b *Backend) LookAtTeam(ctx context.Context, teamID string, heard backend.LookAtTeam) (backend.TeamAnswer, error) {
	return post[backend.TeamAnswer](ctx, b.as("team-looks"), teamTimeout, backend.LookAtTeamPath(teamID), heard)
}

// TakeFacts says whose teams what came in is about. Asked until it is answered, all of its calls as the one request, it is one run.
func (b *Backend) TakeFacts(ctx context.Context, request string, came backend.CameIn) (backend.FactsAnswer, error) {
	return sinceThisRoute(post[backend.FactsAnswer](ctx, b.toItsEnd(factsJob, request), quickTimeout, backend.TakeFactsPath(), came))
}

// FactsGivenUp reports what came in that the backend didn't answer for, first asked at start.
func (b *Backend) FactsGivenUp(request string, start time.Time, err error) {
	b.toItsEnd(factsJob, request).ended(start, err)
}

const factsJob = "came-in"

// sinceThisRoute reads a 404 of a route that refuses nothing it is asked as a build from before the
// route, still answering while a deploy hands over: asked again, like one that doesn't answer.
func sinceThisRoute[A any](answer A, err error) (A, error) {
	if refused := restate.AsTerminalError(err); refused != nil && refused.Code() == http.StatusNotFound {
		err = errors.New(refused.Error())
	}
	return answer, err
}

// RunCheckin runs a check-in the backend has claimed, to its end: one run, however often it is
// asked. The backend knows every check-in it is asked for.
func (b *Backend) RunCheckin(ctx context.Context, checkinID, request string, cmd backend.RunCheckin) (backend.CheckinAnswer, error) {
	return sinceThisRoute(post[backend.CheckinAnswer](ctx, b.toItsEnd("dime-checkins", request), checkinTimeout, backend.RunCheckinPath(checkinID), cmd))
}

// CheckinGivenUp reports a check-in that no call ran to its end: the last ones began at start, and all were sent as request.
func (b *Backend) CheckinGivenUp(request string, start time.Time, err error) {
	b.toItsEnd("dime-checkins", request).ended(start, err)
}

// WriteSettings stores what a user saved, once.
func (b *Backend) WriteSettings(ctx context.Context, userID string, cmd backend.TakeSettings) (backend.SettingsAnswer, error) {
	return post[backend.SettingsAnswer](ctx, b.client, quickTimeout, backend.WriteSettingsPath(userID), cmd)
}

// SaveSettings is WriteSettings for a command from before TakeSettings. Its caller waits a little past the time the
// save is good until, so the call is given that long and a second for its answer.
func (b *Backend) SaveSettings(ctx context.Context, userID string, cmd backend.SaveSettings) (backend.SettingsAnswer, error) {
	limit := min(time.Until(cmd.GoodUntil)+time.Second, quickTimeout)
	return post[backend.SettingsAnswer](ctx, b.client, limit, backend.SaveSettingsPath(userID), cmd)
}

// RedactOldQuestions runs the daily sweep of old question texts.
func (b *Backend) RedactOldQuestions(ctx context.Context) (backend.RetentionAnswer, error) {
	return post[backend.RetentionAnswer](ctx, b.as(retentionJob), sweepTimeout, backend.RedactOldQuestionsPath(), struct{}{})
}
