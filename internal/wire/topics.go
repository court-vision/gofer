package wire

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/court-vision/typestry/go/dataplatform"
)

// maxTopics is how many topics one stream may ask for: more than a night has
// games.
const maxTopics = 32

// Topics is what a stream subscribed to, by GET /v1/live/stream?topics=:
//
//	sheet            the night's stats: snapshot, lines and final events
//	plays            every game's plays as they happen
//	plays:<game id>  one game's plays (as many games as it likes)
//	league:<id>      when our copy of a fantasy league changes (as many as it likes)
//
// comma separated. A stream that asks for nothing gets the sheet, which is all
// there was before topics.
type Topics struct {
	Sheet bool
	Plays bool                            // every game's
	Games map[dataplatform.NBAGameID]bool // these games' plays

	Leagues map[dataplatform.LeagueID]bool // these fantasy leagues' versions
}

var (
	gameID   = regexp.MustCompile(`^[0-9]{10}$`)
	leagueID = regexp.MustCompile(`^[1-9][0-9]{0,8}$`)
)

// ParseTopics reads the topics parameter.
func ParseTopics(raw string) (Topics, error) {
	t := Topics{Games: map[dataplatform.NBAGameID]bool{}, Leagues: map[dataplatform.LeagueID]bool{}}
	if strings.TrimSpace(raw) == "" {
		t.Sheet = true
		return t, nil
	}
	names := strings.Split(raw, ",")
	if len(names) > maxTopics {
		return t, fmt.Errorf("at most %d topics a stream", maxTopics)
	}
	for _, name := range names {
		switch topic, of, one := strings.Cut(strings.TrimSpace(name), ":"); {
		case topic == "sheet" && !one:
			t.Sheet = true
		case topic == "plays" && !one:
			t.Plays = true
		case topic == "plays" && gameID.MatchString(of):
			t.Games[dataplatform.NBAGameID(of)] = true
		case topic == "league" && leagueID.MatchString(of):
			id, _ := strconv.Atoi(of)
			t.Leagues[dataplatform.LeagueID(id)] = true
		default:
			return t, fmt.Errorf("no topic %.40q: ask for sheet, plays, plays:<game id> or league:<id>", name)
		}
	}
	return t, nil
}

func (t Topics) sheet() bool { return t.Sheet }

// playsOf says whether the stream takes a game's plays.
func (t Topics) playsOf(game dataplatform.NBAGameID) bool { return t.Plays || t.Games[game] }
