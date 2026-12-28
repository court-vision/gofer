package watch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"time"
	"unicode"
)

const (
	// askTimeout is how long a service has to answer.
	askTimeout = 10 * time.Second
	// wordsMax is how much of a refusal's own words is passed on.
	wordsMax = 120
)

// refusal is an answer that isn't a 2xx: its status, and its own words if it had any.
type refusal struct {
	status int
	words  string
}

func (r refusal) Error() string {
	if r.words == "" {
		return fmt.Sprintf("answered %d", r.status)
	}
	return fmt.Sprintf("answered %d, %s", r.status, r.words)
}

// newAsker returns the question put to a service: nil when it is up, otherwise why
// not, in words for a message. Each question makes a connection of its own, so that one
// left open to a container that is gone answers for nobody.
func newAsker() func(context.Context, Service) error {
	client := &http.Client{Timeout: askTimeout, Transport: &http.Transport{DisableKeepAlives: true}}
	return func(ctx context.Context, s Service) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.URL, nil)
		if err != nil {
			return errors.New("its address can't be asked")
		}
		req.Header.Set("User-Agent", "court-vision-watcher")
		resp, err := client.Do(req)
		if err != nil {
			return errors.New(why(err))
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil
		}
		return refusal{status: resp.StatusCode, words: said(resp)}
	}
}

// said is the first line of a refusal in plain text, which our own routes write for a
// person to read. Any other body is for a program, or is somebody else's error page.
func said(resp *http.Response) string {
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain") {
		return ""
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4*wordsMax))
	line, _, _ := strings.Cut(strings.TrimSpace(string(body)), "\n")
	line = strings.Map(func(r rune) rune {
		if !unicode.IsPrint(r) || r == unicode.ReplacementChar {
			return -1
		}
		return r
	}, line)
	if words := []rune(line); len(words) > wordsMax {
		return string(words[:wordsMax]) + "..."
	}
	return line
}

// why says what went wrong with a call without quoting its address, which Go's errors
// carry whole and which for the webhook is a secret.
func why(err error) string {
	var timeout interface{ Timeout() bool }
	var dns *net.DNSError
	var op *net.OpError
	var call *url.Error
	switch {
	case errors.As(err, &timeout) && timeout.Timeout():
		return "no answer in time"
	case errors.As(err, &dns):
		return "its address isn't known"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "nothing listens there"
	case errors.Is(err, io.EOF), errors.Is(err, syscall.ECONNRESET):
		return "it hung up"
	case errors.As(err, &op):
		return "it can't be reached"
	case errors.As(err, &call):
		return fmt.Sprintf("the call failed (%T)", call.Err)
	}
	return "the call failed"
}
