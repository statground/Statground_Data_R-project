// Package rblogger shares source identity between the collector and evidence reader.
package rblogger

import (
	"net/url"
	"strings"
)

// CanonicalURL preserves the existing article hash input.
func CanonicalURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	parsed.Scheme = "https"
	parsed.Host = strings.ToLower(parsed.Host)
	parsed.Fragment = ""
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	q := url.Values{}
	for key, values := range parsed.Query() {
		lower := strings.ToLower(key)
		if strings.HasPrefix(lower, "utm_") || lower == "ref" || lower == "source" || lower == "fbclid" || lower == "gclid" {
			continue
		}
		for _, value := range values {
			q.Add(key, value)
		}
	}
	parsed.RawQuery = q.Encode()
	return parsed.String()
}
