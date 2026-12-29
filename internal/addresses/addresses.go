// Package addresses reads a setting that lists services by name: whom the watcher asks whether
// they are up (WATCH_SERVICES), and whom the clock asks what they take (HARDWARE_SERVICES).
package addresses

import (
	"fmt"
	"net/url"
	"strings"
)

// Service is a service's name, and the address to call there, path included.
type Service struct {
	Name string
	URL  string
}

// Read takes name=address, one a line (or with spaces between). setting is what the list is
// called, for the error.
func Read(setting, list string) ([]Service, error) {
	var services []Service
	seen := map[string]bool{}
	for _, part := range strings.Fields(list) {
		name, address, _ := strings.Cut(part, "=")
		u, err := url.Parse(address)
		if name == "" || err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return nil, fmt.Errorf("%s has %q, which is not name=http(s)://address", setting, part)
		}
		if seen[name] {
			return nil, fmt.Errorf("%s has %q twice", setting, name)
		}
		seen[name] = true
		services = append(services, Service{Name: name, URL: address})
	}
	return services, nil
}
