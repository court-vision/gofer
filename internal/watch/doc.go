// Package watch asks every service once a minute whether it is up, and says so in
// Discord when one isn't and when it is back (cmd/watcher).
//
// It is the one other loop we run beside the clock's. James, 2026-12-28: "This is exempt
// from my no loop / poll rule since it's essentially an external service". It took the
// place of Better Stack. It runs on Railway, so that it can ask the services that have no
// public address, and so it can't say that Railway itself is down.
//
// It stands apart from what it watches: it posts to Discord by itself, not through the
// notifier or the metrics proxy, needs no database, and keeps what it knows in memory. It
// sends the metrics proxy who is up too, for the ops dashboard to draw, and goes by nothing
// that comes of it.
package watch
