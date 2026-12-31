package flows

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/court-vision/typestry/go/dataplatform"
)

// What a plan under way has sent is compared byte for byte when it is replayed on a new build, and it lives
// for hours. Both messages hold types that come from the data platform, where nobody would think of the
// order of two fields. When this fails, a plan that is open while the change deploys fails for good
// (README, "Deploys"): deploy it while none is, or keep the old order.
func TestWhatAPlanSendsKeepsItsBytes(t *testing.T) {
	at, tries, mark := time.Date(2026, 12, 29, 7, 15, 0, 0, time.UTC), 2, "abc"
	step := dataplatform.PlanStep{Pipeline: "team_stats", After: []string{"player_game_stats"}, NotBefore: &at, WithoutThemAt: &at,
		RetryMinutes: &tries, Tries: &tries, Mark: &mark}
	for _, one := range []struct {
		sent any
		want string
	}{
		{Errand{Step: step, ClosesAt: at, Again: true},
			`{"step":{"pipeline":"team_stats","after":["player_game_stats"],"without_them_at":"2026-12-29T07:15:00Z","not_before":"2026-12-29T07:15:00Z","tries":2,"retry_minutes":2,"mark":"abc"},"closes_at":"2026-12-29T07:15:00Z","again":true}`},
		{Errand{Step: dataplatform.PlanStep{Pipeline: "team_stats"}, ClosesAt: at},
			`{"step":{"pipeline":"team_stats"},"closes_at":"2026-12-29T07:15:00Z"}`},
		{Queued{Date: "2026-12-28", ClosesAt: &at, RunPipeline: dataplatform.RunPipeline{Pipeline: "team_stats", Mark: &mark}},
			`{"date":"2026-12-28","closes_at":"2026-12-29T07:15:00Z","pipeline":"team_stats","mark":"abc"}`},
		{Queued{Date: "2026-12-28", RunPipeline: dataplatform.RunPipeline{Pipeline: "team_stats"}},
			`{"date":"2026-12-28","pipeline":"team_stats"}`},
	} {
		if got, err := json.Marshal(one.sent); err != nil || string(got) != one.want {
			t.Errorf("%T is sent as\n  %s\nand was\n  %s", one.sent, got, one.want)
		}
	}
}
