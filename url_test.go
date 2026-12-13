package celeris

import (
	"net/url"
	"strings"
	"testing"
)

func TestUnsafeBaseURLsAreRefused(t *testing.T) {
	for _, baseURL := range []string{
		"ws://example.test",
		"https://example.test",
		"wss://user:pass@example.test",
		"wss://example.test?",
		"wss://example.test#",
		"not a url",
		"wss:",
		"",
	} {
		if _, err := validateBaseURL(baseURL, true); err == nil || !strings.HasPrefix(err.Error(), "Invalid connection URL.") {
			t.Errorf("%q: got %v", baseURL, err)
		}
	}
} // end function TestUnsafeBaseURLsAreRefused

func TestLoopbackNeedsTheExplicitOptIn(t *testing.T) {
	for _, host := range []string{"localhost", "LOCALHOST", "127.0.0.1", "127.1.2.3", "[::1]"} {
		if _, err := validateBaseURL("ws://"+host+":19002", false); err == nil {
			t.Errorf("%s accepted without the opt-in", host)
		}

		if parsed, err := validateBaseURL("ws://"+host+":19002", true); err != nil || parsed.Scheme != "ws" {
			t.Errorf("%s refused with the opt-in: %v", host, err)
		}
	}

	for _, host := range []string{"localhost.evil.test", "128.0.0.1", "0.0.0.0", "[::]", "[::ffff:127.0.0.1]"} {
		if _, err := validateBaseURL("ws://"+host, true); err == nil {
			t.Errorf("%s accepted as loopback", host)
		}
	}
} // end function TestLoopbackNeedsTheExplicitOptIn

func TestCredentialURLsKeepThePathAndEncodeValuesOnce(t *testing.T) {
	reference := strings.Repeat("a", 128)

	for _, base := range []string{"wss://example.test", "wss://example.test/", "wss://example.test/prefix///"} {
		original, err := validateBaseURL(base, false)

		if err != nil {
			t.Fatal(err)
		}

		result, err := url.Parse(credentialURL(original, testAppID, reference, Credentials{Payload: "+/%=&識", Signature: "%2B"}))

		if err != nil {
			t.Fatal(err)
		}

		if want := strings.TrimRight(original.Path, "/") + "/channel/" + testAppID + "." + reference; result.Path != want {
			t.Errorf("%s: path %q, want %q", base, result.Path, want)
		}

		if query := result.Query(); query.Get("payload") != "+/%=&識" || query.Get("signature") != "%2B" {
			t.Errorf("%s: query %q", base, result.RawQuery)
		}

		if original.RawQuery != "" {
			t.Errorf("%s: base URL changed", base)
		}
	}
} // end function TestCredentialURLsKeepThePathAndEncodeValuesOnce

func TestCredentialURLsKeepAnEncodedBasePath(t *testing.T) {
	original, err := validateBaseURL("wss://example.test/a%2Fb/", false)

	if err != nil {
		t.Fatal(err)
	}

	got := credentialURL(original, testAppID, "room", Credentials{Payload: "p", Signature: "s"})

	if !strings.HasPrefix(got, "wss://example.test/a%2Fb/channel/"+testAppID+".room?") {
		t.Fatalf("url %q", got)
	}
} // end function TestCredentialURLsKeepAnEncodedBasePath

func TestCredentialURLsKeepTheSeparatorLiteralUnderAPathPrefix(t *testing.T) {
	for _, base := range []string{"wss://example.test", "wss://example.test/prefix/", "wss://example.test/a%2Fb/"} {
		original, err := validateBaseURL(base, false)

		if err != nil {
			t.Fatal(err)
		}

		got := credentialURL(original, testAppID, "room-1", Credentials{Payload: "p", Signature: "s"})

		if !strings.Contains(got, "/channel/"+testAppID+".room-1?") || strings.Contains(strings.ToLower(got), "%2e") {
			t.Errorf("%s: url %q", base, got)
		}

		parsed, err := url.Parse(got)

		if err != nil {
			t.Fatal(err)
		}

		if !strings.HasSuffix(parsed.EscapedPath(), "/channel/"+testAppID+".room-1") {
			t.Errorf("%s: escaped path %q", base, parsed.EscapedPath())
		}
	}
} // end function TestCredentialURLsKeepTheSeparatorLiteralUnderAPathPrefix
