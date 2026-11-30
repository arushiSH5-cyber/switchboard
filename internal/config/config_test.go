package config

import (
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	good := `{"providers":{"p":{"type":"openai","base_url":"http://x/v1"}},
	  "routes":{"m":{"targets":[{"provider":"p","model":"x"}]}},
	  "tenants":[{"name":"n","team":"t","keys_sha256":["` + HashKey("k") + `"]}]}`
	c, err := Parse([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	if c.Routes["m"].Strategy != "weighted" || c.Retry.MaxAttempts != 3 {
		t.Fatal("defaults not applied")
	}
	bad := map[string]string{
		"raw key":       strings.Replace(good, HashKey("k"), "sk-raw-key", 1),
		"unknown field": strings.Replace(good, `"routes"`, `"rotes":{}, "routes"`, 1),
		"bad provider":  strings.Replace(good, `"provider":"p"`, `"provider":"q"`, 1),
		"bad strategy":  strings.Replace(good, `"targets"`, `"strategy":"random","targets"`, 1),
	}
	for name, b := range bad {
		if _, err := Parse([]byte(b)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
