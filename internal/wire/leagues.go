package wire

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/court-vision/typestry/go/dataplatform"
)

// ParseLeague reads where a league stands, as the flows send it.
func ParseLeague(body []byte) (dataplatform.LeagueAt, error) {
	var at dataplatform.LeagueAt
	if err := json.Unmarshal(body, &at); err != nil {
		return at, fmt.Errorf("not a league: %w", err)
	}
	if at.LeagueID < 1 || at.Version < 1 {
		return at, errors.New("a league has an id and a version")
	}
	return at, nil
}

// PublishedLeague is what one word of a league did.
type PublishedLeague struct {
	News bool // the version isn't the one that was held
	Sent int  // frames queued
}

// PublishLeague takes the version a league is at, holds it, and tells the streams
// that follow the league when it is news. ErrClosed: this wire is going, and took
// nothing; the sender tells the next one.
func (h *Hub) PublishLeague(at dataplatform.LeagueAt) (PublishedLeague, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return PublishedLeague{}, ErrClosed
	}
	if h.leagues[at.LeagueID] == at.Version {
		return PublishedLeague{}, nil
	}
	h.leagues[at.LeagueID] = at.Version
	h.seq++
	f := h.leagueFrame("league", at)
	return PublishedLeague{News: true, Sent: h.send(f, func(t Topics) bool { return t.Leagues[at.LeagueID] })}, nil
}

// heldLeagues says where each league a stream follows stands as the stream opens,
// in events of a name of their own: it is no news, but a browser that knew another
// version has missed some. A league this wire has yet to hear of isn't there. h.mu held.
func (h *Hub) heldLeagues(t Topics) []byte {
	var frames []byte
	for _, id := range slices.Sorted(maps.Keys(t.Leagues)) {
		if version, held := h.leagues[id]; held {
			frames = append(frames, h.leagueFrame("league_held", dataplatform.LeagueAt{LeagueID: id, Version: version})...)
		}
	}
	return frames
}

func (h *Hub) leagueFrame(event string, at dataplatform.LeagueAt) []byte {
	data, _ := json.Marshal(at)
	return frame(h.seq, event, data)
}
