// Package redact removes common PII and secrets from prompts before they
// leave the network. It is pattern-based: it catches structured identifiers
// (emails, phone numbers, card numbers, SSNs, IPs, API keys) and will miss
// free-text PII such as names and addresses.
package redact

import (
	"regexp"
	"strings"
)

type rule struct {
	label string
	re    *regexp.Regexp
	check func(string) bool
}

var rules = []rule{
	{"EMAIL", regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`), nil},
	{"API_KEY", regexp.MustCompile(`\b(?:sk-(?:ant-|proj-)?[A-Za-z0-9_\-]{16,}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_\-]{35}|gh[pousr]_[A-Za-z0-9]{36,}|xox[abprs]-[A-Za-z0-9\-]{10,})`), nil},
	{"CARD", regexp.MustCompile(`\b(?:\d[ \-]?){12,18}\d\b`), luhn},
	{"SSN", regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`), nil},
	{"PHONE", regexp.MustCompile(`(?:\+?1[ .\-]?)?\(?\b\d{3}\)?[ .\-]?\d{3}[ .\-]?\d{4}\b`), nil},
	{"IP", regexp.MustCompile(`\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b`), nil},
}

// Text returns s with matches replaced by [LABEL], and how many were replaced per label.
func Text(s string, counts map[string]int) string {
	for _, r := range rules {
		s = r.re.ReplaceAllStringFunc(s, func(m string) string {
			if r.check != nil && !r.check(m) {
				return m
			}
			if counts != nil {
				counts[r.label]++
			}
			return "[" + r.label + "]"
		})
	}
	return s
}

func luhn(s string) bool {
	digits := strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' {
			return r
		}
		return -1
	}, s)
	if len(digits) < 13 || len(digits) > 19 {
		return false
	}
	sum, alt := 0, false
	for i := len(digits) - 1; i >= 0; i-- {
		d := int(digits[i] - '0')
		if alt {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		alt = !alt
	}
	return sum%10 == 0
}
