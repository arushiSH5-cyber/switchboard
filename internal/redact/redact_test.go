package redact

import "testing"

func TestRedact(t *testing.T) {
	cases := map[string]string{
		"email me at a.b+c@mail.example.org":        "email me at [EMAIL]",
		"ssn 123-45-6789":                           "ssn [SSN]",
		"visa 4111-1111-1111-1111":                  "visa [CARD]",
		"order 1234 5678 9012 3456 (fails luhn)":    "order 1234 5678 9012 3456 (fails luhn)",
		"call +1 (408) 555-0199":                    "call [PHONE]",
		"from 192.168.1.20":                         "from [IP]",
		"key sk-ant-abcdefghijklmnopqrstuvwxyz0123": "key [API_KEY]",
		"nothing here":                              "nothing here",
	}
	for in, want := range cases {
		if got := Text(in, nil); got != want {
			t.Errorf("Text(%q) = %q, want %q", in, got, want)
		}
	}
}
