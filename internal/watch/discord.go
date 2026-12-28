package watch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

const (
	postTimeout = 10 * time.Second
	// messageMax is Discord's limit for a message. It says characters. We count as UTF-16
	// does, where an emoji is two, so that a full message fits however Discord counts.
	messageMax = 2000
)

// ErrNoWebhook: Discord doesn't know the webhook (any more), so no message will ever
// arrive.
var ErrNoWebhook = errors.New("Discord doesn't know the webhook in ALERT_WEBHOOK_URL")

// ErrRefused: Discord won't have this message, however often it is sent.
var ErrRefused = errors.New("Discord refuses the message")

// NewDiscord returns what posts a message to the webhook. Its errors never hold the
// webhook's address.
func NewDiscord(webhook string) func(context.Context, string) error {
	client := &http.Client{
		Timeout: postTimeout,
		// A webhook answers where it is asked. The address isn't handed on to anybody else.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return func(ctx context.Context, text string) error {
		body, err := json.Marshal(map[string]any{
			"username": "watcher",
			"content":  text,
			// What a service said about itself must not ring everybody.
			"allowed_mentions": map[string]any{"parse": []string{}},
		})
		if err != nil {
			return errors.New("the message can't be written")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhook, bytes.NewReader(body))
		if err != nil {
			return errors.New("the webhook's address can't be asked")
		}
		// Without it Discord takes a message that it then doesn't keep, and says nothing.
		query := req.URL.Query()
		query.Set("wait", "true")
		req.URL.RawQuery = query.Encode()
		req.Header.Set("Content-Type", "application/json")
		// Discord asks for a name in this form, and may turn a library's own away.
		req.Header.Set("User-Agent", "DiscordBot (https://github.com/court-vision/gofer, 1)")
		resp, err := client.Do(req)
		if err != nil {
			return errors.New(why(err))
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
		switch {
		case resp.StatusCode >= 200 && resp.StatusCode < 300:
			return nil
		case resp.StatusCode == http.StatusUnauthorized, resp.StatusCode == http.StatusNotFound:
			return ErrNoWebhook
		case resp.StatusCode == http.StatusBadRequest:
			return ErrRefused
		}
		// 429 and 5xx, and the 403 that Discord's edge gives a crowded address, pass.
		return fmt.Errorf("Discord answered %d", resp.StatusCode)
	}
}
