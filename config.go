package main

import (
	"fmt"
	"os"
	"strconv"
)

// Config is read once from the environment; the bridge is stateless and
// disposable — all durable state lives in the database DATABASE_URL points at.
type Config struct {
	// Database DSN; the engine follows the scheme.
	//
	//	postgres://…  the whatsmeow session store and the bridge's own
	//	              session-mapping table live in the `whatsmeow` schema;
	//	              a search_path option is appended if the DSN has none.
	//	file:… │ sqlite:…
	//	              embedded SQLite, no server to run — the file holds both.
	//	              Put it on a persistent volume: it IS the session.
	DatabaseURL string
	// Base URL of the receiver every session delivers to unless its pairing
	// named its own (POST /sessions webhook_url), e.g.
	// http://kong:8000/functions/v1. Optional: a bridge whose sessions all
	// name their receiver needs none, and a pairing that names none is
	// refused when this is unset.
	OpenBSPURL string
	// Shared bearer token, used in both directions: the bridge authenticates
	// its posts to whatsapp-web-webhook / whatsapp-web-management with it,
	// and requires it on calls to its own HTTP endpoints.
	BridgeToken string
	// HTTP listen address for dispatcher/management calls: host:port, or
	// unix:<path> for a socket the bridge's own user alone may open.
	ListenAddr string
	// EXIT_WITH_STDIN set: the bridge exits when its stdin closes, so a
	// parent holding the other end takes the bridge with it when it goes.
	ExitWithStdin bool
	// How many days of history a pairing asks the phone for (HISTORY_DAYS).
	// The request rides the pairing, so a number already paired keeps what
	// it got.
	HistoryDays uint32
	// The largest history sync imported, in MB as it inflates (HISTORY_MAX_MB):
	// what one takes in memory is many times that.
	HistoryMaxMB int
	// The delivery window of a session that asks none (WINDOW_HOURS), and the
	// longest one a session may ask (WINDOW_MAX_HOURS), in hours.
	WindowHours    int
	WindowMaxHours int
	// What seals the devices' long-term keys (SEALER, sealer.go).
	Sealer SealerConfig
}

// DEFAULT_WINDOW_HOURS is the window a session has when neither it nor
// WINDOW_HOURS names one: the 12 hours v0.3.0 gave every session.
// DEFAULT_WINDOW_MAX_HOURS is the most a session may ask when WINDOW_MAX_HOURS
// says nothing: a week, which a pull session pays for in disk with its unread
// media.
const (
	DEFAULT_WINDOW_HOURS     = 12
	DEFAULT_WINDOW_MAX_HOURS = 168
)

// DEFAULT_HISTORY_DAYS is the history a pairing asks for when HISTORY_DAYS
// says nothing.
const DEFAULT_HISTORY_DAYS = 60

// DEFAULT_HISTORY_MAX_MB is the largest history sync imported when HISTORY_MAX_MB
// says nothing.
const DEFAULT_HISTORY_MAX_MB = 128

func ConfigFromEnv() (*Config, error) {
	cfg := &Config{
		DatabaseURL: os.Getenv("DATABASE_URL"),
		OpenBSPURL:  os.Getenv("OPENBSP_URL"),
		BridgeToken: os.Getenv("BRIDGE_TOKEN"),
		ListenAddr:  os.Getenv("LISTEN_ADDR"),

		ExitWithStdin: os.Getenv("EXIT_WITH_STDIN") != "",
	}

	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL is required")
	}
	if cfg.BridgeToken == "" {
		return nil, fmt.Errorf("BRIDGE_TOKEN is required")
	}
	days, err := historyDays(os.Getenv("HISTORY_DAYS"))
	if err != nil {
		return nil, err
	}
	cfg.HistoryDays = days
	if cfg.HistoryMaxMB, err = historyMaxMB(os.Getenv("HISTORY_MAX_MB")); err != nil {
		return nil, err
	}
	if cfg.WindowHours, cfg.WindowMaxHours, err = windowHours(
		os.Getenv("WINDOW_HOURS"), os.Getenv("WINDOW_MAX_HOURS"),
	); err != nil {
		return nil, err
	}
	if cfg.Sealer, err = sealerConfigFromEnv(); err != nil {
		return nil, err
	}
	if cfg.ListenAddr == "" {
		// PaaS convention (Zeabur/Heroku/...): the platform announces the
		// port it routes traffic to via PORT.
		if port := os.Getenv("PORT"); port != "" {
			cfg.ListenAddr = ":" + port
		} else {
			// local default: loopback only — the bearer token authenticates callers,
			// it does not do LAN-perimeter duty. LISTEN_ADDR widens deliberately.
			cfg.ListenAddr = "127.0.0.1:8081"
		}
	}

	return cfg, nil
}

// historyDays reads HISTORY_DAYS: a whole number of days, at least one, and
// DEFAULT_HISTORY_DAYS when unset.
func historyDays(raw string) (uint32, error) {
	if raw == "" {
		return DEFAULT_HISTORY_DAYS, nil
	}
	days, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || days == 0 {
		return 0, fmt.Errorf("HISTORY_DAYS must be a whole number of days, 1 or more (got %q)", raw)
	}
	return uint32(days), nil
}

// historyMaxMB reads HISTORY_MAX_MB: a whole number of MB, at least one, and
// DEFAULT_HISTORY_MAX_MB when unset.
func historyMaxMB(raw string) (int, error) {
	if raw == "" {
		return DEFAULT_HISTORY_MAX_MB, nil
	}
	mb, err := strconv.ParseUint(raw, 10, 16)
	if err != nil || mb == 0 {
		return 0, fmt.Errorf("HISTORY_MAX_MB must be a whole number of MB, 1 or more (got %q)", raw)
	}
	return int(mb), nil
}

// windowHours reads WINDOW_HOURS and WINDOW_MAX_HOURS: whole numbers of hours,
// at least one, the default no longer than the most a session may ask, each its
// DEFAULT_ when unset.
func windowHours(rawDefault, rawMax string) (int, int, error) {
	read := func(name, raw string, fallback int) (int, error) {
		if raw == "" {
			return fallback, nil
		}
		hours, err := strconv.Atoi(raw)
		if err != nil || hours < 1 {
			return 0, fmt.Errorf("%s must be a whole number of hours, 1 or more (got %q)", name, raw)
		}
		return hours, nil
	}
	def, err := read("WINDOW_HOURS", rawDefault, DEFAULT_WINDOW_HOURS)
	if err != nil {
		return 0, 0, err
	}
	most, err := read("WINDOW_MAX_HOURS", rawMax, max(DEFAULT_WINDOW_MAX_HOURS, def))
	if err != nil {
		return 0, 0, err
	}
	if def > most {
		return 0, 0, fmt.Errorf("WINDOW_HOURS (%d) is longer than WINDOW_MAX_HOURS (%d)", def, most)
	}
	return def, most, nil
}
