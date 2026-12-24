package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"go.mau.fi/whatsmeow/store/sqlstore"
	waLog "go.mau.fi/whatsmeow/util/log"
	_ "modernc.org/sqlite"
)

const schemaName = "whatsmeow"

// Store wraps the whatsmeow session container plus the bridge's own
// session-mapping table (device JID ↔ OpenBSP organization/address). On
// Postgres both live in the lent `whatsmeow` schema; OpenBSP never reads it.
// On SQLite the file IS the schema — one bridge, one file.
type Store struct {
	DB        *sql.DB
	Container *sqlstore.Container
	// Where the devices' long-term keys live while a sealer seals them (devices.go).
	keys *keyring

	// Each session's rule, as bridge_filters keeps it (filter.go).
	filters filterCache
}

// isSQLite reports whether the DSN asks for the embedded engine. Explicit
// schemes only — a bare path is ambiguous and stays an error, so a typo'd
// Postgres DSN never silently becomes a private local database.
func isSQLite(dsn string) bool {
	for _, prefix := range []string{"file:", "sqlite:", "sqlite3:"} {
		if strings.HasPrefix(dsn, prefix) {
			return true
		}
	}
	return false
}

// OpenStore opens the durable store the bridge runs on. The ENGINE follows the
// DSN scheme: `postgres://…` (the deployed tier — one database for many
// services, the whatsmeow schema lent to us) or `file:…` / `sqlite:…` (the
// local/single-tenant tier — no server to run; the file rides the data volume,
// which is also where the Signal keys belong). Both are first-class in
// whatsmeow's sqlstore; only the plumbing below differs.
func OpenStore(ctx context.Context, databaseURL string, log waLog.Logger) (*Store, error) {
	if isSQLite(databaseURL) {
		return openSQLite(ctx, databaseURL, log)
	}
	return openPostgres(ctx, databaseURL, log)
}

func openPostgres(ctx context.Context, databaseURL string, log waLog.Logger) (*Store, error) {
	dsn := databaseURL
	appendParam := func(param string) {
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		dsn += sep + param
	}
	if !strings.Contains(dsn, "search_path") {
		appendParam("search_path=" + schemaName)
	}
	// Transaction-mode poolers (Supavisor/pgbouncer port 6543) route each
	// transaction to a different backend, which breaks pgx's default
	// prepared-statement cache ("prepared statement stmtcache_... does not
	// exist/already exists"). Simple protocol works everywhere; override in
	// the DSN if you are on a direct connection and want extended protocol.
	if !strings.Contains(dsn, "default_query_exec_mode") {
		appendParam("default_query_exec_mode=simple_protocol")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}

	// One small bounded pool for everything; never connect-per-message.
	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)

	if _, err := db.ExecContext(ctx, "create schema if not exists "+schemaName); err != nil {
		return nil, fmt.Errorf("create schema: %w", err)
	}

	return finishOpen(ctx, db, "postgres", log)
}

func openSQLite(ctx context.Context, databaseURL string, log waLog.Logger) (*Store, error) {
	// modernc.org/sqlite is PURE GO on purpose: the image builds with
	// CGO_ENABLED=0 into distroless/static, so a cgo driver (mattn) would
	// break the deployment, not just the build.
	dsn := strings.TrimPrefix(strings.TrimPrefix(databaseURL, "sqlite3:"), "sqlite:")
	if !strings.HasPrefix(dsn, "file:") {
		dsn = "file:" + dsn
	}
	appendParam := func(param string) {
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		dsn += sep + param
	}
	// whatsmeow's schema is relational and relies on cascades; SQLite enforces
	// foreign keys only when asked, per connection.
	if !strings.Contains(dsn, "foreign_keys") {
		appendParam("_pragma=foreign_keys(1)")
	}
	// WAL lets the session's writes proceed while a dispatch call reads.
	if !strings.Contains(dsn, "journal_mode") {
		appendParam("_pragma=journal_mode(WAL)")
	}
	if !strings.Contains(dsn, "busy_timeout") {
		appendParam("_pragma=busy_timeout(5000)")
	}

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}

	// SQLite takes ONE writer. The Postgres pool above is a server assumption;
	// here concurrency belongs in the queue, not the connection count.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0) // a file handle does not go stale

	return finishOpen(ctx, db, "sqlite3", log)
}

// finishOpen runs the parts that are identical on both engines: the whatsmeow
// store migrations and the bridge's own mapping table (portable DDL — SQLite
// has supported UPSERT since 3.24).
func finishOpen(ctx context.Context, db *sql.DB, dialect string, log waLog.Logger) (*Store, error) {
	container := sqlstore.NewWithDB(db, dialect, log)
	if err := container.Upgrade(ctx); err != nil {
		return nil, fmt.Errorf("upgrade whatsmeow store: %w", err)
	}

	if _, err := db.ExecContext(ctx, `
		create table if not exists bridge_sessions (
			device_jid      text primary key,
			organization_id text not null,
			address         text not null,
			agent_id        text not null default '',
			webhook_url     text not null default '',
			delivery        text not null default 'push',
			window_hours    integer not null default 0
		)`); err != nil {
		return nil, fmt.Errorf("create bridge_sessions: %w", err)
	}

	// Batches owed to a receiver (see Outbox), and the words that must reach it
	// as surely as they do (kind). The id orders a session's rows, oldest due
	// first, which is one place the engines need their own words; a medium's
	// bytes are the other.
	identity, bytes := "integer primary key autoincrement", "blob"
	if dialect == "postgres" {
		identity, bytes = "bigint generated by default as identity primary key", "bytea"
	}
	for _, statement := range []string{
		`create table if not exists bridge_outbox (
			id          ` + identity + `,
			address     text not null,
			webhook_url text not null default '',
			kind        text not null default 'batch',
			payload     text not null,
			queued_at   bigint not null
		)`,
		`create index if not exists bridge_outbox_address on bridge_outbox (address, id)`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return nil, fmt.Errorf("create bridge_outbox: %w", err)
		}
	}

	// A pull session's items and the media they name, until its consumer reads
	// them (see Stream), and the highest cursor the consumer was given. An item's
	// id is its place in the stream, and neither engine hands an id out twice, so
	// a cursor this store gave never passes an item unseen, and one above the
	// highest it gave is another store's.
	for _, statement := range []string{
		`create table if not exists bridge_stream (
			id        ` + identity + `,
			address   text not null,
			kind      text not null,
			payload   text not null,
			queued_at bigint not null
		)`,
		`create index if not exists bridge_stream_address on bridge_stream (address, id)`,
		`create table if not exists bridge_stream_media (
			id        text primary key,
			address   text not null,
			item      bigint,
			mime_type text not null,
			name      text not null default '',
			data      ` + bytes + ` not null,
			stored_at bigint not null
		)`,
		`create index if not exists bridge_stream_media_item on bridge_stream_media (address, item)`,
		`create table if not exists bridge_stream_read (
			address text primary key,
			handed  bigint not null
		)`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return nil, fmt.Errorf("create bridge_stream: %w", err)
		}
	}

	// What intake keeps before it tells WhatsApp a message arrived (intake.go): the
	// offline queue held while it drains, the history syncs still to import, and
	// the tries of a message not written yet.
	for _, statement := range []string{
		`create table if not exists bridge_held (
			id        ` + identity + `,
			address   text not null,
			payload   text not null,
			queued_at bigint not null
		)`,
		`create index if not exists bridge_held_address on bridge_held (address, id)`,
		`create table if not exists bridge_history_pending (
			id           ` + identity + `,
			address      text not null,
			notification ` + bytes + ` not null,
			no_history   integer not null default 0,
			since        bigint not null default 0,
			tries        integer not null default 0,
			queued_at    bigint not null
		)`,
		`create index if not exists bridge_history_pending_address on bridge_history_pending (address, id)`,
		`create table if not exists bridge_intake_tries (
			address    text not null,
			message_id text not null,
			tries      integer not null,
			at         bigint not null,
			primary key (address, message_id)
		)`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return nil, fmt.Errorf("create intake tables: %w", err)
		}
	}

	// The devices' sealed keys, while a sealer seals them (devices.go).
	if err := createSealedKeys(ctx, db, bytes); err != nil {
		return nil, fmt.Errorf("create bridge_sealed_keys: %w", err)
	}

	// Every poll seen, by its external id: a vote names its choices only by their
	// SHA-256, so reading one back needs the names the poll hashed.
	if _, err := db.ExecContext(ctx, `
		create table if not exists bridge_polls (
			external_id text primary key,
			question    text not null,
			options     text not null
		)`); err != nil {
		return nil, fmt.Errorf("create bridge_polls: %w", err)
	}

	// Every message that offered choices, by its external id: an answer to one goes
	// out in the shape that message expects, naming the option's id.
	if _, err := db.ExecContext(ctx, `
		create table if not exists bridge_interactive (
			external_id text primary key,
			data        text not null
		)`); err != nil {
		return nil, fmt.Errorf("create bridge_interactive: %w", err)
	}

	// Each voter's latest pick on a poll, the tally a vote carries.
	if _, err := db.ExecContext(ctx, `
		create table if not exists bridge_poll_votes (
			poll_id  text not null,
			voter    text not null,
			selected text not null,
			voted_at bigint not null,
			primary key (poll_id, voter)
		)`); err != nil {
		return nil, fmt.Errorf("create bridge_poll_votes: %w", err)
	}

	// The people whose profile each session has read once (profiles.go), under
	// the session's key.
	if _, err := db.ExecContext(ctx, `
		create table if not exists bridge_profiles (
			account    text not null,
			peer       text not null,
			read_at    bigint not null,
			picture_id text not null default '',
			picture    text not null default '',
			primary key (account, peer)
		)`); err != nil {
		return nil, fmt.Errorf("create bridge_profiles: %w", err)
	}

	if err := createFilters(ctx, db); err != nil {
		return nil, fmt.Errorf("create bridge_filters: %w", err)
	}

	// The chats each session has seen, and their anchors (chats.go).
	if err := createChats(ctx, db); err != nil {
		return nil, fmt.Errorf("create bridge_chats: %w", err)
	}

	// The history requests running, so that a restart ends them (historyrequest.go).
	if err := createHistoryRequests(ctx, db); err != nil {
		return nil, fmt.Errorf("create bridge_history_requests: %w", err)
	}

	// The dispatches' idempotency keys and their answers (dispatches.go).
	if err := createDispatchesTable(ctx, db); err != nil {
		return nil, err
	}

	// Existing databases predate these columns; neither engine has a portable
	// IF NOT EXISTS for one, so the duplicate-column error is the no-op path.
	for _, column := range []string{
		"agent_id text not null default ''",
		"webhook_url text not null default ''",
		"delivery text not null default 'push'",
		"window_hours integer not null default 0",
	} {
		if _, err := db.ExecContext(ctx, `alter table bridge_sessions add column `+column); err == nil {
			log.Infof("Added bridge_sessions.%s", strings.Fields(column)[0])
		}
	}
	if _, err := db.ExecContext(ctx, `alter table bridge_outbox add column kind text not null default 'batch'`); err == nil {
		log.Infof("Added bridge_outbox.kind")
	}

	if err := keySessionRows(ctx, db, log); err != nil {
		return nil, fmt.Errorf("key rows by session: %w", err)
	}

	return &Store{DB: db, Container: container, keys: &keyring{db: db, inner: container, log: log}}, nil
}

// migrationSessionKeys is the marker keySessionRows leaves in bridge_migrations
// once it has run.
const migrationSessionKeys = "session_keys"

// keySessionRows files the rows a bridge kept under a number alone, before
// sessions were keyed by owner and number, under the session that number's
// mapping names: the stream's items and media, the outbox's batches, and the
// profiles read. Its owner is the organization the session was paired with. A
// number two owners' mappings name goes to the first by device: a bridge before
// keys held one session per number, and its rows were that number's. Rows of a
// number no mapping names stay as they are, read by the number alone
// (Stream.Keys).
//
// It runs once, on the first open, and leaves a marker row saying so: run on
// every start, it would file a stream a logged-out session left under its number
// into whichever owner pairs that number next, and the rows of a binary rolled
// back to v0.3.0 into the session it shares a number with. A profile the session
// already holds under its key keeps that row, the number's is dropped. Rows found
// under a mapped number on a later start are said once, and left where they are.
func keySessionRows(ctx context.Context, db *sql.DB, log waLog.Logger) error {
	if _, err := db.ExecContext(ctx, `
		create table if not exists bridge_migrations (
			name   text primary key,
			ran_at bigint not null
		)`); err != nil {
		return err
	}
	var ran int
	if err := db.QueryRowContext(ctx, `
		select count(*) from bridge_migrations where name = $1`, migrationSessionKeys).Scan(&ran); err != nil {
		return err
	}
	if ran > 0 {
		return sayUnkeyedRows(ctx, db, log)
	}

	rows, err := db.QueryContext(ctx, `
		select organization_id, address from bridge_sessions order by device_jid`)
	if err != nil {
		return err
	}
	var keys []sessionKey
	for rows.Next() {
		var key sessionKey
		if err := rows.Scan(&key.owner, &key.address); err != nil {
			rows.Close()
			return err
		}
		keys = append(keys, key)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, key := range keys {
		moved := int64(0)
		for _, statement := range []string{
			`update bridge_stream set address = $1 where address = $2`,
			`update bridge_stream_media set address = $1 where address = $2`,
			`update bridge_outbox set address = $1 where address = $2`,
			`insert into bridge_profiles (account, peer, read_at, picture_id, picture)
			select cast($1 as text), peer, read_at, picture_id, picture from bridge_profiles where account = $2
			on conflict (account, peer) do nothing`,
		} {
			result, err := tx.ExecContext(ctx, statement, key.String(), key.address)
			if err != nil {
				return err
			}
			n, _ := result.RowsAffected()
			moved += n
		}
		if _, err := tx.ExecContext(ctx, `delete from bridge_profiles where account = $1`, key.address); err != nil {
			return err
		}
		if moved > 0 {
			log.Infof("Filed %d row(s) of %s under its session %s", moved, key.address, key)
		}
	}
	if _, err := tx.ExecContext(ctx, `
		insert into bridge_migrations (name, ran_at) values ($1, $2) on conflict (name) do nothing`,
		migrationSessionKeys, time.Now().UnixMilli()); err != nil {
		return err
	}
	return tx.Commit()
}

// sayUnkeyedRows logs, in one line, the rows under a number alone that a mapping
// names, which a binary rolled back to v0.3.0 writes once the rows are keyed: no
// session of the number reads them, and nothing files them.
func sayUnkeyedRows(ctx context.Context, db *sql.DB, log waLog.Logger) error {
	rows, err := db.QueryContext(ctx, `
		select address, count(*) from (
			select address from bridge_stream
			union all select address from bridge_stream_media
			union all select address from bridge_outbox
			union all select account from bridge_profiles
		) unkeyed
		where address in (select address from bridge_sessions)
		group by address order by address`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var found []string
	for rows.Next() {
		var (
			number string
			n      int
		)
		if err := rows.Scan(&number, &n); err != nil {
			return err
		}
		found = append(found, fmt.Sprintf("%s (%d)", number, n))
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(found) > 0 {
		log.Warnf("Rows under a session's number alone, which a binary rolled back to v0.3.0 writes, are read by no session: %s. "+
			"Only the store's backup from before the upgrade keeps what the rollback wrote", strings.Join(found, ", "))
	}
	return nil
}

// SessionMapping links a whatsmeow device to the OpenBSP organization and
// organizations_addresses.address ('whatsapp-web' service, canonical bare
// digits) it serves.
type SessionMapping struct {
	DeviceJID      string
	OrganizationID string
	Address        string
	// Empty means the address is the org's shared inbox; set, it names the
	// member whose personal session this is (organizations_addresses.agent_id).
	AgentID string
	// Where this session's traffic is delivered — the base the webhook, media
	// and session-event routes resolve against. Named by whoever asked for
	// the pairing (POST /sessions); empty means the bridge-wide OPENBSP_URL,
	// which is the only receiver open-bsp-api ever names.
	WebhookURL string
	// How the traffic travels: "push", posted to WebhookURL, or "pull", kept in
	// the bridge's stream for a consumer that reads it (Stream). Chosen at
	// pairing; anything but "pull" is push, so a row from before is.
	Delivery string
	// The session's delivery window in hours; 0 is the bridge's
	// (DELIVERY_WINDOW), and so is every row from before sessions had one.
	WindowHours int
}

func (s *Store) SaveMapping(ctx context.Context, m SessionMapping) error {
	return saveMappingOn(ctx, s.DB, m)
}

// saveMappingOn is SaveMapping in a transaction, or on the database.
func saveMappingOn(ctx context.Context, db execer, m SessionMapping) error {
	_, err := db.ExecContext(ctx, `
		insert into bridge_sessions (device_jid, organization_id, address, agent_id, webhook_url, delivery, window_hours)
		values ($1, $2, $3, $4, $5, $6, $7)
		on conflict (device_jid) do update
		set organization_id = excluded.organization_id, address = excluded.address,
		    agent_id = excluded.agent_id, webhook_url = excluded.webhook_url,
		    delivery = excluded.delivery, window_hours = excluded.window_hours`,
		m.DeviceJID, m.OrganizationID, m.Address, m.AgentID, m.WebhookURL, m.Delivery, m.WindowHours)
	return err
}

// SavePairing writes what makes a completed pairing its owner's session, all of it
// or nothing: its mapping, in place of the one of the device it replaces (replaced,
// "" for none), and its rule (API.md, Pairing a number again): the one the pairing
// named, when it named one; else the one kept, when it replaces a session; else
// none, so a rule left under the key does not judge a pairing that named none.
func (s *Store) SavePairing(ctx context.Context, m SessionMapping, replaced string, rule *filterRule) error {
	key := sessionKey{owner: m.OrganizationID, address: m.Address}.String()
	s.filters.write.Lock()
	defer s.filters.write.Unlock()
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if replaced != "" {
		if _, err := tx.ExecContext(ctx, `delete from bridge_sessions where device_jid = $1`, replaced); err != nil {
			return err
		}
	}
	if err := saveMappingOn(ctx, tx, m); err != nil {
		return err
	}
	switch {
	case rule != nil:
		err = saveRuleOn(ctx, tx, key, rule)
	case replaced == "":
		_, err = tx.ExecContext(ctx, `delete from bridge_filters where session = $1`, key)
	}
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if rule != nil || replaced == "" {
		s.filters.set(key, rule)
	}
	return nil
}

func (s *Store) GetMapping(ctx context.Context, deviceJID string) (*SessionMapping, error) {
	m := SessionMapping{DeviceJID: deviceJID}
	err := s.DB.QueryRowContext(ctx, `
		select organization_id, address, agent_id, webhook_url, delivery, window_hours
		from bridge_sessions where device_jid = $1`,
		deviceJID).Scan(&m.OrganizationID, &m.Address, &m.AgentID, &m.WebhookURL, &m.Delivery, &m.WindowHours)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &m, nil
}

// DevicesGone is every device a mapping names and the session store no longer has.
func (s *Store) DevicesGone(ctx context.Context) (jids []string, err error) {
	rows, err := s.DB.QueryContext(ctx, `
		select device_jid from bridge_sessions
		where not exists (select 1 from whatsmeow_device where whatsmeow_device.jid = bridge_sessions.device_jid)
		order by device_jid`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var jid string
		if err := rows.Scan(&jid); err != nil {
			return nil, err
		}
		jids = append(jids, jid)
	}
	return jids, rows.Err()
}

// SaveWindow keeps the window a session asked for since its pairing.
func (s *Store) SaveWindow(ctx context.Context, deviceJID string, hours int) error {
	_, err := s.DB.ExecContext(ctx, `
		update bridge_sessions set window_hours = $2 where device_jid = $1`, deviceJID, hours)
	return err
}

// owedTerms is how a session's owed items are kept: how long they are owed, the
// agent its words name, and whether a mapping still names the session.
type owedTerms struct {
	window  time.Duration
	agentID string
	mapped  bool
}

// termsOf reads session's owedTerms, a session key, off its mapping: the stream
// and the outbox read them there, not off the session in memory, since what they
// hold outlives the session and is swept before a restart registers it again. A
// key no mapping names any more (its session logged out, or a number from before
// keys) is owed for the bridge's window. Two devices of one key, the moment a
// pairing again overlaps the one it replaces, are owed for the longer.
func termsOf(ctx context.Context, db *sql.DB, session string) (owedTerms, error) {
	key, ok := parseSessionKey(session)
	if !ok {
		return owedTerms{window: DELIVERY_WINDOW}, nil
	}
	var (
		devices int
		hours   int
		terms   owedTerms
	)
	err := db.QueryRowContext(ctx, `
		select count(*), coalesce(max(window_hours), 0), coalesce(max(agent_id), '') from bridge_sessions
		where organization_id = $1 and address = $2`,
		key.owner, key.address).Scan(&devices, &hours, &terms.agentID)
	if err != nil {
		return owedTerms{}, err
	}
	terms.window, terms.mapped = windowHoursOr(hours), devices > 0
	return terms, nil
}

// windowHoursOr is a window of hours, 0 being the bridge's.
func windowHoursOr(hours int) time.Duration {
	if hours > 0 {
		return time.Duration(hours) * time.Hour
	}
	return DELIVERY_WINDOW
}

// ForgetAccount drops what the bridge keeps for a session whose device is gone:
// its mapping, the profiles it read, the history syncs it had yet to import and
// the tries of messages it had yet to write (a device that is gone is sent
// neither again), and, once no session of the number is
// left, the polls and choices the account's messages carried and the votes on its
// polls. OpenBSP holds the history, so a new pairing of the number starts with
// none of it. A poll, a choice or a vote is keyed by an external id, which opens
// with the account's own number (externalID), so every owner of the number reads
// the same rows, and they go with the last of them. The session's outbox rows
// stay, and its stream: they are what its consumer is still owed, the word of the
// logout among them.
func (s *Store) ForgetAccount(ctx context.Context, deviceJID string, key sessionKey) error {
	return s.forgetAccount(ctx, deviceJID, key, false)
}

// ForgetReplaced is ForgetAccount for a device its owner paired again, but for its
// mapping, which went as the new pairing's was saved (SavePairing), and the history
// syncs it kept and had yet to import: they are under the key the new pairing
// keeps, which imports them (Manager.replace).
func (s *Store) ForgetReplaced(ctx context.Context, key sessionKey) error {
	return s.forgetAccount(ctx, "", key, true)
}

func (s *Store) forgetAccount(ctx context.Context, deviceJID string, key sessionKey, replaced bool) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	queries := []string{
		`delete from bridge_profiles where account = $1`,
		`delete from bridge_intake_tries where address = $1`,
	}
	if !replaced {
		queries = append(queries, `delete from bridge_history_pending where address = $1`)
		// the owner too: the device's JID may be another owner's pairing by now
		if _, err := tx.ExecContext(ctx, `
			delete from bridge_sessions where device_jid = $1 and organization_id = $2`, deviceJID, key.owner); err != nil {
			return err
		}
	}
	for _, query := range queries {
		if _, err := tx.ExecContext(ctx, query, key.String()); err != nil {
			return err
		}
	}

	var others int
	if err := tx.QueryRowContext(ctx, `
		select count(*) from bridge_sessions where address = $1 and organization_id <> $2`, key.address, key.owner,
	).Scan(&others); err != nil {
		return err
	}
	if others == 0 {
		ids := "wmw." + key.address + ".%"
		for _, query := range []string{
			`delete from bridge_polls where external_id like $1`,
			`delete from bridge_poll_votes where poll_id like $1`,
			`delete from bridge_interactive where external_id like $1`,
		} {
			if _, err := tx.ExecContext(ctx, query, ids); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

// SavePoll keeps a poll's question and options. A poll never changes once sent,
// so a second sighting (an echo, a history import) keeps the first.
func (s *Store) SavePoll(ctx context.Context, externalID string, poll PollData) error {
	options, err := json.Marshal(poll.Options)
	if err != nil {
		return err
	}
	_, err = s.DB.ExecContext(ctx, `
		insert into bridge_polls (external_id, question, options)
		values ($1, $2, $3)
		on conflict (external_id) do nothing`,
		externalID, poll.Question, string(options))
	return err
}

// GetPoll is the poll kept under externalID, or nil when the bridge never saw it.
func (s *Store) GetPoll(ctx context.Context, externalID string) (*PollData, error) {
	var (
		poll    PollData
		options string
	)
	err := s.DB.QueryRowContext(ctx, `
		select question, options from bridge_polls where external_id = $1`,
		externalID).Scan(&poll.Question, &options)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(options), &poll.Options); err != nil {
		return nil, err
	}
	return &poll, nil
}

// AddPollOption appends option to the poll kept under externalID, answering
// whether the bridge keeps such a poll. An option the poll has is kept once.
func (s *Store) AddPollOption(ctx context.Context, externalID, option string) (bool, error) {
	poll, err := s.GetPoll(ctx, externalID)
	if err != nil || poll == nil {
		return false, err
	}
	if slices.Contains(poll.Options, option) {
		return true, nil
	}
	options, err := json.Marshal(append(poll.Options, option))
	if err != nil {
		return false, err
	}
	_, err = s.DB.ExecContext(ctx, `
		update bridge_polls set options = $2 where external_id = $1`,
		externalID, string(options))
	return err == nil, err
}

// ProfileRead answers whether account has read peer's profile before.
func (s *Store) ProfileRead(ctx context.Context, account, peer string) (bool, error) {
	var one int
	err := s.DB.QueryRowContext(ctx, `
		select 1 from bridge_profiles where account = $1 and peer = $2`,
		account, peer).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}

// SaveProfileRead notes that account read peer's profile at at, its picture the
// one WhatsApp names pictureID, kept at picture.
func (s *Store) SaveProfileRead(ctx context.Context, account, peer string, at time.Time, pictureID, picture string) error {
	_, err := s.DB.ExecContext(ctx, `
		insert into bridge_profiles (account, peer, read_at, picture_id, picture)
		values ($1, $2, $3, $4, $5)
		on conflict (account, peer) do update
		set read_at = excluded.read_at, picture_id = excluded.picture_id, picture = excluded.picture`,
		account, peer, at.UnixMilli(), pictureID, picture)
	return err
}

// ProfilePicture is the picture kept of peer's profile, by the id WhatsApp
// named it with; both empty when none was.
func (s *Store) ProfilePicture(ctx context.Context, account, peer string) (pictureID, picture string, err error) {
	err = s.DB.QueryRowContext(ctx, `
		select picture_id, picture from bridge_profiles where account = $1 and peer = $2`,
		account, peer).Scan(&pictureID, &picture)
	if err == sql.ErrNoRows {
		return "", "", nil
	}
	return pictureID, picture, err
}

// SaveInteractive keeps the choices a message offered (InteractiveData as JSON).
// A message never changes its choices, so a second sighting keeps the first.
func (s *Store) SaveInteractive(ctx context.Context, externalID string, data json.RawMessage) error {
	_, err := s.DB.ExecContext(ctx, `
		insert into bridge_interactive (external_id, data) values ($1, $2)
		on conflict (external_id) do nothing`,
		externalID, string(data))
	return err
}

// GetInteractive is the choices kept under externalID, or nil when the bridge
// never saw that message offer any.
func (s *Store) GetInteractive(ctx context.Context, externalID string) (*InteractiveData, error) {
	var raw string
	err := s.DB.QueryRowContext(ctx,
		`select data from bridge_interactive where external_id = $1`, externalID).Scan(&raw)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var data InteractiveData
	if err := json.Unmarshal([]byte(raw), &data); err != nil {
		return nil, err
	}
	return &data, nil
}

// SaveVote records voter's pick on a poll, unless the pick already kept is newer:
// a history import can arrive after the live votes it predates.
func (s *Store) SaveVote(ctx context.Context, pollID, voter string, selected []string, at time.Time) error {
	picks, err := json.Marshal(selected)
	if err != nil {
		return err
	}
	_, err = s.DB.ExecContext(ctx, `
		insert into bridge_poll_votes (poll_id, voter, selected, voted_at)
		values ($1, $2, $3, $4)
		on conflict (poll_id, voter) do update
		set selected = excluded.selected, voted_at = excluded.voted_at
		where bridge_poll_votes.voted_at <= excluded.voted_at`,
		pollID, voter, string(picks), at.UnixMilli())
	return err
}

// PollResults tallies the picks kept for a poll, one entry per option in the poll's
// order, its voters in the order they voted. A pick no option names is not counted.
func (s *Store) PollResults(ctx context.Context, pollID string, options []string) ([]PollResult, error) {
	rows, err := s.DB.QueryContext(ctx, `
		select voter, selected from bridge_poll_votes
		where poll_id = $1 order by voted_at, voter`,
		pollID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	results := make([]PollResult, len(options))
	index := make(map[string]int, len(options))
	for i, option := range options {
		results[i] = PollResult{Option: option, Voters: []string{}}
		index[option] = i
	}
	for rows.Next() {
		var voter, picks string
		if err := rows.Scan(&voter, &picks); err != nil {
			return nil, err
		}
		var selected []string
		if err := json.Unmarshal([]byte(picks), &selected); err != nil {
			return nil, err
		}
		for _, option := range selected {
			if i, ok := index[option]; ok {
				results[i].Voters = append(results[i].Voters, voter)
				results[i].Votes++
			}
		}
	}
	return results, rows.Err()
}
