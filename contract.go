package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"strings"
)

// The bridge serves contract 2 (API.md) and keeps serving contract 1, what
// v0.3.0 served, to a consumer that does not ask for 2. A request asks with the
// Bridge-Contract header; a route new in contract 2 answers in its words whatever
// the request says, since no consumer of contract 1 calls it.
const (
	contractHeader = "Bridge-Contract"
	// What every response says: the highest contract the bridge serves.
	contractServed = "2.0"
	bridgeVersion  = "0.4.0"
)

// contractsServed are the majors a request may name.
var contractsServed = []string{"1", "2"}

// contractState is what one request speaks: the major its header named, 0 when
// it named none, and whether the route it reached is contract 2's own. The
// route's half is known only once the route is, so it is set as the request is
// served (contract2Route).
type contractState struct {
	asked int
	route bool
	// The request is a dispatch: its refusals say it sent nothing.
	sends bool
}

type contractKey struct{}

func contractOf(r *http.Request) *contractState {
	if state, ok := r.Context().Value(contractKey{}).(*contractState); ok {
		return state
	}
	return &contractState{}
}

// speaks2 answers whether the request is answered in contract 2's words: JSON
// errors, and 429 for a rate limit.
func speaks2(r *http.Request) bool {
	state := contractOf(r)
	return state.asked >= 2 || state.route
}

// contract2Route marks the request as one on a route of contract 2's own, which
// answers in its words header or not.
func contract2Route(r *http.Request) {
	contractOf(r).route = true
}

// contractMajor reads the header's value, `<major>` or `<major>.<minor>`, into
// the major it names, if it is one the bridge serves. A minor only adds, so any
// minor of a served major is served.
func contractMajor(raw string) (int, bool) {
	major, _, _ := strings.Cut(strings.TrimSpace(raw), ".")
	for _, served := range contractsServed {
		if major == served {
			n, _ := strconv.Atoi(major)
			return n, true
		}
	}
	return 0, false
}

// withContract is the outermost layer: every response says the contract the
// bridge serves, and a request that names one it does not is refused before
// anything else reads it.
func withContract(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(contractHeader, contractServed)
		state := &contractState{}
		if raw := r.Header.Get(contractHeader); raw != "" {
			major, ok := contractMajor(raw)
			if !ok {
				writeAPIError(w, true, http.StatusBadRequest, "contract_unsupported",
					fmt.Sprintf("this bridge serves contracts %s, not %q", strings.Join(contractsServed, " and "), raw),
					map[string]any{"supported": contractsServed})
				return
			}
			state.asked = major
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), contractKey{}, state)))
	})
}

// apiError answers a refusal: as contract 2's JSON when the request speaks it,
// else as contract 1's plain text, the message alone, byte for byte what v0.3.0
// answered. An empty code is the one the status stands for (statusCode). extra
// adds its fields to the JSON; plain text has no room for them.
func apiError(w http.ResponseWriter, r *http.Request, status int, code, message string, extra map[string]any) {
	if contractOf(r).sends && sentNothing(status) {
		extra = maps.Clone(extra)
		if extra == nil {
			extra = map[string]any{}
		}
		extra["sent"] = false
	}
	writeAPIError(w, speaks2(r), status, code, message, extra)
}

// sentNothing is a dispatch's refusal that says nothing went out (API.md,
// Dispatch's errors).
func sentNothing(status int) bool {
	switch status {
	case http.StatusConflict, http.StatusUnprocessableEntity, http.StatusTooManyRequests, http.StatusServiceUnavailable:
		return true
	}
	return false
}

func writeAPIError(w http.ResponseWriter, asJSON bool, status int, code, message string, extra map[string]any) {
	if !asJSON {
		http.Error(w, message, status)
		return
	}
	if code == "" {
		code = statusCode(status)
	}
	body := make(map[string]any, len(extra)+2)
	for key, value := range extra {
		body[key] = value
	}
	body["code"] = code
	body["message"] = message
	w.Header().Del("Content-Length")
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// statusCode is the code a refusal carries when its caller names none: the one
// API.md gives the status, or a plain word for a status it gives none.
func statusCode(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "bad_request"
	case http.StatusUnauthorized:
		return "unauthorized"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusConflict:
		return "conflict"
	case http.StatusNotAcceptable:
		return "refused"
	case http.StatusUnprocessableEntity:
		return "invalid"
	case http.StatusTooManyRequests:
		return "rate_limited"
	case http.StatusInternalServerError:
		return "internal"
	case http.StatusBadGateway:
		return "upstream"
	case http.StatusServiceUnavailable:
		return "unavailable"
	}
	return "error"
}

// sendError answers a WhatsApp request that failed, by sendErrorStatus: what
// clears on its own is the session's link, anything else WhatsApp's refusal.
func sendError(w http.ResponseWriter, r *http.Request, err error) {
	status := sendErrorStatus(err)
	code := "refused"
	if status == http.StatusServiceUnavailable {
		code = "not_connected"
	}
	apiError(w, r, status, code, err.Error(), nil)
}

// capabilities is GET /capabilities: what the bridge does, for every session it
// holds. A key is declared once what it promises is served, and a missing key
// means unsupported, so the declaration grows with the bridge.
func (s *Server) capabilities() map[string]any {
	return map[string]any{
		"contract": contractServed,
		"platform": "whatsapp",
		"bridge":   "open-bsp-whatsmeow/" + bridgeVersion,
		"delivery": []string{deliveryPush, deliveryPull},
		"pairing":  map[string]any{"methods": []string{"qr", "phone"}, "steps": []string{}},
		"window":   map[string]any{"default_hours": int(DELIVERY_WINDOW.Hours()), "max_hours": int(WINDOW_MAX.Hours())},
		"filter":   map[string]any{"watch_only": []string{"broadcast", "min_members"}},
		"chats":    map[string]any{"list": "seen", "join": []string{}},
		"history":  map[string]any{"at_pairing": true, "read": nil, "request": "before_message"},
		"members": map[string]any{"roles": []string{"creator", "admin", "member"},
			"joined_at": false, "invited_by": false, "paged": false},
		"people":   map[string]any{"kinds": []string{"phone", "lid"}, "about": true, "picture_visibility": false},
		"media":    map[string]any{"fetch": "eager", "until": "ack", "max_bytes": STREAM_MEDIA_MAX},
		"dispatch": map[string]any{"sends": true, "idempotency": true},
		"revokes":  map[string]any{"chatless": false},
		"sessions": map[string]any{"import": false, "release": false},
		"words": []string{"connected", "disconnected", "logged_out", "temporary_ban", "replaced",
			"client_outdated", "profile", "gap", "history_done"},
	}
}

// unsupported answers a call a capability this bridge does not declare would
// serve: 501, in contract 2's words, naming the capability.
func unsupported(w http.ResponseWriter, r *http.Request, capability, message string) {
	contract2Route(r)
	apiError(w, r, http.StatusNotImplemented, "unsupported", message, map[string]any{"capability": capability})
}

// handlePairingStep is POST /sessions/pending/{id}: a WhatsApp pairing waits
// for no code and no password, so it takes no steps.
func (s *Server) handlePairingStep(w http.ResponseWriter, r *http.Request) {
	unsupported(w, r, "pairing.steps", "a WhatsApp pairing takes no steps: the QR code or the phone's code is all")
}

// handleImport is POST /sessions/import, and handleStart POST
// /sessions/{session}/start, which starts what an import left stopped: a
// WhatsApp session is never moved between holders.
func (s *Server) handleImport(w http.ResponseWriter, r *http.Request) {
	unsupported(w, r, "sessions.import", "importing a session is not this bridge's: pair the number")
}

func (s *Server) handleStart(w http.ResponseWriter, r *http.Request) {
	unsupported(w, r, "sessions.import", "starting an imported session is not this bridge's: it imports none")
}

func (s *Server) handleCapabilities(w http.ResponseWriter, r *http.Request) {
	contract2Route(r)
	writeJSON(w, s.capabilities())
}
