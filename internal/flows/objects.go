package flows

import (
	"maps"
	"time"

	"gofer/internal/reporter"

	"github.com/court-vision/typestry/go/backend"
	"github.com/court-vision/typestry/go/dataplatform"
	restate "github.com/restatedev/sdk-go"
	"github.com/rs/zerolog"
)

// persistent is every object's rule for a call to this service that fails (it is
// down, or crashed): Restate tries again for as long as it takes. Restate's own
// rule gives up after 70 tries, about an hour, and then parks the call; a parked
// call keeps its key, so everything after it for that team or night (commands,
// timers, the list Timers reads at startup) would wait until someone resumed it by hand.
var persistent = restate.WithInvocationRetryPolicy(
	restate.WithInitialRetryInterval(200*time.Millisecond), restate.WithRetryIntervalFactor(2),
	restate.WithMaxRetryInterval(30*time.Second), restate.WithMaxRetryAttempts(1_000_000_000))

// Handlers is the handlers of each object, and of Facts, which has no key. Only an object that has one for it is given
// a time (giveTime).
var Handlers = map[string][]string{
	backend.PickupsObject:     PickupsHandlers,
	backend.PickupObject:      PickupHandlers,
	backend.LaneObject:        LaneHandlers,
	backend.AskObject:         AskHandlers,
	backend.AccountObject:     AccountHandlers,
	backend.CheckinObject:     CheckinHandlers,
	backend.TeamObject:        TeamHandlers,
	backend.CalendarObject:    CalendarHandlers,
	dataplatform.NightObject:  NightHandlers,
	MorningObject:             MorningHandlers,
	PlanObject:                PlanHandlers,
	PipelineObject:            PipelineHandlers,
	QueueObject:               QueueHandlers,
	dataplatform.EngineObject: EngineHandlers,
	dataplatform.SourceObject: SourceHandlers,
	NewsReaderObject:          NewsReaderHandlers,
	LateScratchObject:         LateScratchHandlers,
	FactsService:              FactsHandlers,
	backend.LeagueObject:      LeagueHandlers,
	TimersObject:              TimersHandlers,
}

// Services are what the flows call.
type Services struct {
	Backend      *Backend
	DataPlatform *DataPlatform
	Features     *Features
	Metrics      *Metrics
	Leagues      bool // LEAGUES_IN_FLOWS: our copy of each fantasy league is kept
	// TellPages takes the version each league is at, for the pages that show it (League.Tell).
	TellPages func(dataplatform.LeagueAt)

	// LastRead is when an outside source was last read (zero: not yet), which goes on every
	// few minutes, day and night.
	LastRead func() time.Time
}

// Connect makes the clients for the addresses cfg has. Each look and each run of a job
// is measured (reporter).
func Connect(cfg Config, log zerolog.Logger) Services {
	reports := reporter.New(log)
	return Services{
		Backend:      NewBackend(cfg.BackendURL, cfg.Token, reports),
		DataPlatform: NewDataPlatform(cfg.DataPlatformURL, cfg.Token, reports),
		Features:     NewFeatures(cfg.FeaturesURL, cfg.FeaturesToken, reports),
		Metrics:      NewMetrics(cfg.MetricsURL, cfg.MetricsToken, reports),
		Leagues:      cfg.Leagues,
		LastRead:     reports.LastDone,
	}
}

// Objects are the definitions this service serves, over those services' steps.
func (s Services) Objects() []restate.ServiceDefinition {
	objects := []restate.ServiceDefinition{
		Pickups{Backend: s.Backend}.Definition(),
		Pickup{Backend: s.Backend}.Definition(),
		Lane{Backend: s.Backend}.Definition(),
		Ask{Backend: s.Backend}.Definition(),
		Account{Backend: s.Backend}.Definition(),
		Checkin{Backend: s.Backend}.Definition(),
		Team{Backend: s.Backend}.Definition(),
		LateScratch{Backend: s.Backend}.Definition(),
		Facts{Backend: s.Backend}.Definition(),
		Calendar{DataPlatform: s.DataPlatform, Backend: s.Backend, Metrics: s.Metrics}.Definition(),
		Night{DataPlatform: s.DataPlatform}.Definition(),
		Morning{DataPlatform: s.DataPlatform}.Definition(),
		Plan{DataPlatform: s.DataPlatform}.Definition(),
		Pipeline{DataPlatform: s.DataPlatform}.Definition(),
		Queue{DataPlatform: s.DataPlatform}.Definition(),
		Engine{Features: s.Features, DataPlatform: s.DataPlatform}.Definition(),
		Source{DataPlatform: s.DataPlatform}.Definition(),
		NewsReader{DataPlatform: s.DataPlatform}.Definition(),
		Timers{Backend: s.Backend, DataPlatform: s.DataPlatform, Metrics: s.Metrics, Leagues: s.Leagues}.Definition(),
	}
	if s.Leagues {
		objects = append(objects, League{DataPlatform: s.DataPlatform, Tell: s.TellPages}.Definition())
	}
	return objects
}

// Served is the handlers of those objects, which registration waits for.
func (s Services) Served() map[string][]string {
	served := maps.Clone(Handlers)
	if !s.Leagues {
		delete(served, backend.LeagueObject)
	}
	return served
}
