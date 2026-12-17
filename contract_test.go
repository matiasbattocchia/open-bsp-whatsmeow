package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"

	waLog "go.mau.fi/whatsmeow/util/log"
)

// contractCall is one call to the bridge's routes, with the bearer and, when
// contract is not empty, the Bridge-Contract header.
func contractCall(t *testing.T, server *httptest.Server, method, path, contract, body string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, server.URL+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer t")
	if contract != "" {
		req.Header.Set(contractHeader, contract)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp, data
}

// A refusal stays contract 1's plain text for a consumer that does not ask for
// contract 2: OpenBSP's dispatcher reads the body as the reason it stamps on the
// row, so JSON leaking into it would be what the row says. Asked for, the same
// refusal is JSON, with the code that says what it is.
func TestARefusalIsPlainTextUntilContract2IsAsked(t *testing.T) {
	m, _ := pullHarness(t)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	defer server.Close()
	dispatch := `{"type": "message", "record": {"organization_address": "5491177777777",
		"conversation_address": "5491166666666", "content": {"type": "text", "text": "hola"}}}`

	resp, data := contractCall(t, server, http.MethodPost, "/dispatch", "", dispatch)
	if resp.StatusCode != http.StatusNotFound || string(data) != "unknown session 5491177777777\n" ||
		resp.Header.Get("Content-Type") != "text/plain; charset=utf-8" {
		t.Errorf("contract 1: %d %q %q", resp.StatusCode, resp.Header.Get("Content-Type"), data)
	}
	if got := resp.Header.Get(contractHeader); got != contractServed {
		t.Errorf("contract 1's answer says it serves %q, want %q", got, contractServed)
	}

	for _, asked := range []string{"2", "2.0"} {
		resp, data = contractCall(t, server, http.MethodPost, "/dispatch", asked, dispatch)
		var refusal struct{ Code, Message string }
		if err := json.Unmarshal(data, &refusal); err != nil || resp.StatusCode != http.StatusNotFound ||
			resp.Header.Get("Content-Type") != "application/json" || refusal.Code != "unknown_session" {
			t.Errorf("contract %s: %d %q %s", asked, resp.StatusCode, resp.Header.Get("Content-Type"), data)
		}
	}

	// contract 1 asked by name is contract 1
	if resp, data := contractCall(t, server, http.MethodPost, "/dispatch", "1", dispatch); string(data) != "unknown session 5491177777777\n" {
		t.Errorf("contract 1 by name: %d %q", resp.StatusCode, data)
	}
}

// A request naming a contract the bridge does not serve is refused before
// anything reads it, saying which it serves; so is a bearer that is wrong, and
// both say the contract the bridge serves.
func TestARequestForAContractNotServedIsRefused(t *testing.T) {
	m, _ := pullHarness(t)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	defer server.Close()

	resp, data := contractCall(t, server, http.MethodGet, "/capabilities", "3", "")
	var refusal struct {
		Code      string
		Supported []string
	}
	if err := json.Unmarshal(data, &refusal); err != nil || resp.StatusCode != http.StatusBadRequest ||
		refusal.Code != "contract_unsupported" || strings.Join(refusal.Supported, ",") != "1,2" {
		t.Errorf("contract 3: %d %s", resp.StatusCode, data)
	}

	req, _ := http.NewRequest(http.MethodGet, server.URL+"/capabilities", nil)
	req.Header.Set("Authorization", "Bearer tt")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || resp.Header.Get(contractHeader) != contractServed {
		t.Errorf("a bearer one letter longer: %d, contract %q", resp.StatusCode, resp.Header.Get(contractHeader))
	}
}

// The declaration names the contract every response's header does: a consumer
// that reads one and branches on the other never sees them disagree.
func TestCapabilitiesNameTheContractServed(t *testing.T) {
	m, _ := pullHarness(t)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	defer server.Close()

	resp, data := contractCall(t, server, http.MethodGet, "/capabilities", "", "")
	var declared map[string]any
	if err := json.Unmarshal(data, &declared); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("capabilities: %d %s", resp.StatusCode, data)
	}
	if declared["contract"] != resp.Header.Get(contractHeader) || declared["platform"] != "whatsapp" {
		t.Errorf("declared %v under header %q", declared, resp.Header.Get(contractHeader))
	}
}

// documentedCapabilities is the WhatsApp declaration API.md shows under
// GET /capabilities: the JSON block there whose platform is whatsapp.
func documentedCapabilities(t *testing.T) map[string]any {
	t.Helper()
	doc, err := os.ReadFile("API.md")
	if err != nil {
		t.Fatal(err)
	}
	_, section, ok := strings.Cut(string(doc), "\n### GET /capabilities\n")
	if !ok {
		t.Fatal("API.md has no GET /capabilities section")
	}
	section, _, _ = strings.Cut(section, "\n### ")
	for _, block := range strings.Split(section, "```json\n")[1:] {
		block, _, _ = strings.Cut(block, "```")
		var declared map[string]any
		if err := json.Unmarshal([]byte(block), &declared); err != nil {
			t.Fatalf("a capabilities block of API.md does not parse: %v\n%s", err, block)
		}
		if declared["platform"] == "whatsapp" {
			return declared
		}
	}
	t.Fatal("API.md shows no WhatsApp capabilities")
	return nil
}

// What GET /capabilities serves is what API.md shows for WhatsApp, key for key,
// all but the bridge's version. Catches a capability flipped in the code and not
// in the document a consumer reads, or the other way round.
func TestCapabilitiesAreWhatAPIMdShows(t *testing.T) {
	m, _ := pullHarness(t)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	defer server.Close()

	resp, data := contractCall(t, server, http.MethodGet, "/capabilities", "", "")
	var served map[string]any
	if err := json.Unmarshal(data, &served); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("capabilities: %d %s", resp.StatusCode, data)
	}
	documented := documentedCapabilities(t)
	for _, declared := range []map[string]any{served, documented} {
		if bridge, _ := declared["bridge"].(string); !strings.HasPrefix(bridge, "open-bsp-whatsmeow/") {
			t.Errorf("bridge is %q", declared["bridge"])
		}
		delete(declared, "bridge")
	}
	for key, value := range served {
		if want, ok := documented[key]; !ok {
			t.Errorf("%s is served and not in API.md: %v", key, value)
		} else if !reflect.DeepEqual(value, want) {
			t.Errorf("%s is served as %v, API.md shows %v", key, value, want)
		}
	}
	for key, value := range documented {
		if _, ok := served[key]; !ok {
			t.Errorf("%s is in API.md and not served: %v", key, value)
		}
	}
}

// The session's routes are one family behind a single pattern, which every
// pairing route is more specific than: a pairing whose id spells a leaf is still
// the pairing's, and a session's leaf is still the session's.
func TestASessionsRoutesLeaveThePairingsAlone(t *testing.T) {
	m, session := pullHarness(t)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	defer server.Close()

	if resp, data := contractCall(t, server, http.MethodGet, "/sessions/pending/media", "", ""); string(data) != "unknown pairing session\n" {
		t.Errorf("a pairing named media: %d %q", resp.StatusCode, data)
	}
	path := "/sessions/" + session.Address + "/media/0123456789abcdef"
	if resp, data := contractCall(t, server, http.MethodGet, path, "", ""); !strings.HasPrefix(string(data), "no such medium") {
		t.Errorf("a session's medium: %d %q", resp.StatusCode, data)
	}
}

// What a capability WhatsApp does not declare would serve answers 501 in JSON,
// naming the capability, header or not, and changes nothing: a release above all,
// which before this logged the account out. The session stays held, its device
// linked and its store as it was. Catches a consumer that asks to release a
// session losing it, and Telegram's routes answering WhatsApp's consumers 404.
func TestWhatWhatsAppDoesNotDeclareAnswers501AndChangesNothing(t *testing.T) {
	m, _ := pullHarness(t)
	session := heldSession(t, m, "acme", "5491155550100", 1)
	key := session.key().String()
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	defer server.Close()
	before := deviceState(t, m)

	for _, call := range []struct{ method, path, capability string }{
		{http.MethodDelete, "/sessions/" + key + "?logout=false", "sessions.release"},
		{http.MethodDelete, "/sessions/" + session.Address + "?logout=false", "sessions.release"},
		{http.MethodPost, "/sessions/pending/4be0a1c39f2d7e18", "pairing.steps"},
		{http.MethodPost, "/sessions/import", "sessions.import"},
		{http.MethodPost, "/sessions/" + key + "/start", "sessions.import"},
	} {
		resp, data := contractCall(t, server, call.method, call.path, "", `{"code": "41532"}`)
		var refusal struct{ Code, Capability string }
		if err := json.Unmarshal(data, &refusal); err != nil || resp.StatusCode != http.StatusNotImplemented ||
			refusal.Code != "unsupported" || refusal.Capability != call.capability {
			t.Errorf("%s %s: %d %s, want 501 unsupported %s", call.method, call.path, resp.StatusCode, data, call.capability)
		}
	}
	if m.Get(session.key()) != session {
		t.Error("the session the release named is no longer held")
	}
	if after := deviceState(t, m); !reflect.DeepEqual(after, before) {
		t.Errorf("the store changed:\nbefore %v\nafter  %v", before, after)
	}
}

// A bearer refused on a route of contract 2's own, or on one named by a session's
// key, is JSON 401 unauthorized without the header, as everything those routes
// answer is; contract 1's routes named by number keep v0.3.0's plain text.
// Catches the refusal written before the route said whose it is.
func TestAWrongBearerIsRefusedInTheRoutesOwnWords(t *testing.T) {
	m, session := pullHarness(t)
	server := httptest.NewServer((&Server{cfg: &Config{BridgeToken: "t"}, manager: m, log: waLog.Noop}).routes())
	defer server.Close()
	key, number := session.key().String(), session.Address
	refused := func(method, path, bearer string) (*http.Response, string) {
		t.Helper()
		req, _ := http.NewRequest(method, server.URL+path, strings.NewReader(`{}`))
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		return resp, string(data)
	}

	for _, call := range []struct{ method, path string }{
		{http.MethodGet, "/capabilities"},
		{http.MethodGet, "/sessions"},
		{http.MethodPost, "/sessions/import"},
		{http.MethodPost, "/sessions/pending/4be0a1c39f2d7e18"},
		{http.MethodGet, "/sessions/" + key},
		{http.MethodPatch, "/sessions/" + key},
		{http.MethodDelete, "/sessions/" + key},
		{http.MethodPost, "/sessions/" + key + "/pull"},
		{http.MethodGet, "/sessions/" + key + "/filter"},
		{http.MethodPut, "/sessions/" + key + "/filter"},
		{http.MethodPost, "/sessions/" + key + "/dispatch"},
		{http.MethodPost, "/sessions/" + key + "/start"},
		{http.MethodGet, "/sessions/" + key + "/people/self"},
		{http.MethodGet, "/sessions/" + key + "/chats"},
		{http.MethodPost, "/sessions/" + key + "/chats/120363000000000001@g.us/history"},
		{http.MethodGet, "/sessions/" + key + "/contacts"},
	} {
		for _, bearer := range []string{"", "tt"} {
			resp, data := refused(call.method, call.path, bearer)
			var refusal struct{ Code string }
			if err := json.Unmarshal([]byte(data), &refusal); err != nil || resp.StatusCode != http.StatusUnauthorized ||
				resp.Header.Get("Content-Type") != "application/json" || refusal.Code != "unauthorized" {
				t.Errorf("%s %s, bearer %q: %d %q, want JSON 401 unauthorized", call.method, call.path, bearer, resp.StatusCode, data)
			}
		}
	}
	for _, call := range []struct{ method, path string }{
		{http.MethodPost, "/dispatch"},
		{http.MethodPost, "/sessions"},
		{http.MethodGet, "/sessions/pending/4be0a1c39f2d7e18"},
		{http.MethodGet, "/sessions/" + number},
		{http.MethodPost, "/sessions/" + number + "/pull"},
		{http.MethodGet, "/contacts/" + number},
		{http.MethodGet, "/groups/" + number},
	} {
		if resp, data := refused(call.method, call.path, "tt"); resp.StatusCode != http.StatusUnauthorized || data != "unauthorized\n" {
			t.Errorf("%s %s: %d %q, want contract 1's plain 401", call.method, call.path, resp.StatusCode, data)
		}
	}
}
