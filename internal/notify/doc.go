// Package notify is the notification service (cmd/notifier): it sends a push or
// an email to a user, for any service that asks, and nothing else of ours sends
// either. What an alert says stays with the service that knows what happened.
//
// It only sends. It polls nothing, keeps no table of its own, and never tries
// again by itself: a caller that gets no answer, or a 5xx, asks again with the
// same key.
package notify
