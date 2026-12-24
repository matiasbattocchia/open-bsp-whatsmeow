package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strings"
	"time"
)

// OpenBSP is the HTTP client for the two edge functions the bridge talks to:
// whatsapp-web-webhook (message traffic) and whatsapp-web-management
// (session lifecycle events). The bridge holds no Supabase credentials —
// just the shared bridge token.
//
// The receiver is PER SESSION: each paired account delivers to the base its
// pairing named (SessionMapping.WebhookURL), and the bridge-wide OPENBSP_URL
// is what a session that named none falls back to. One sidecar, many
// consumers — `at` derives the client a session posts through.
type OpenBSP struct {
	baseURL string
	token   string
	http    *http.Client
	// Media uploads are sized in megabytes where the calls above are sized in
	// kilobytes, so they get their own client and a deadline per request
	// instead of one flat Timeout that has to suit both.
	mediaHTTP *http.Client
}

func NewOpenBSP(cfg *Config) *OpenBSP {
	return &OpenBSP{
		baseURL:   cfg.OpenBSPURL,
		token:     cfg.BridgeToken,
		http:      &http.Client{Timeout: 30 * time.Second},
		mediaHTTP: &http.Client{},
	}
}

// at is the client a session delivers through: this one, or a copy aimed at
// base when the session named its own receiver. Everything but the address is
// shared — one token, one pair of HTTP clients — so a bridge serving many
// consumers still holds one connection pool.
func (o *OpenBSP) at(base string) *OpenBSP {
	if base == "" {
		return o
	}
	aimed := *o
	aimed.baseURL = base
	return &aimed
}

// Base is where this client delivers — the address a relative media_url
// resolves against, since the consumer that sent it is the one being posted to.
func (o *OpenBSP) Base() string {
	return o.baseURL
}

// How long to wait for an upload of size bytes. whatsmeow calls event
// handlers synchronously, so this deadline is also how long one medium can
// hold up the rest of the session's events — hence a budget that grows with
// the payload rather than a flat ceiling sized for the worst case. The floor
// covers a cold start of the edge function; the cap bounds the stall for a
// 50 MB upload (MAX_STORAGE_UPLOAD_SIZE) on a slow link.
func mediaUploadTimeout(size int) time.Duration {
	const (
		floor   = 30 * time.Second
		perMB   = 10 * time.Second
		ceiling = 5 * time.Minute
	)

	budget := floor + time.Duration(size/(1000*1000))*perMB
	if budget > ceiling {
		return ceiling
	}
	return budget
}

// WebhookBatch mirrors the connector webhook contract: CONTRACT.md, and the
// header of supabase/functions/generic-webhook/index.ts in open-bsp-api.
type WebhookBatch struct {
	// The session the batch is of, `<address>@<owner>` (sessionKey); the
	// outbox stamps it as it takes the batch. Contract 1's consumers read the
	// number off OrganizationAddress and pass over it.
	Session             string `json:"session,omitempty"`
	OrganizationAddress string `json:"organization_address"`
	// True on history batches (a pairing's backfill, a history request's answer)
	// — the connector flags those rows so automation skips them; never set on
	// live traffic.
	History bool `json:"history,omitempty"`
	// The history request a history batch answers (historyrequest.go); none on a
	// pairing's backfill.
	Request  string           `json:"request,omitempty"`
	Messages []WebhookMessage `json:"messages,omitempty"`
	Statuses []WebhookStatus  `json:"statuses,omitempty"`
	Contacts []WebhookContact `json:"contacts,omitempty"`
	Rooms    []WebhookRoom    `json:"rooms,omitempty"`
	Edits    []WebhookEdit    `json:"edits,omitempty"`
	Revokes  []WebhookRevoke  `json:"revokes,omitempty"`
	Typing   []WebhookTyping  `json:"typing,omitempty"`
	// Chats the session's rule refuses, announced so its consumer can offer to
	// watch them (chats.go): content-free, never a message or a sender.
	ChatSeen []ChatSeen `json:"chat_seen,omitempty"`
}

// WebhookTyping is a chat's typing state as WhatsApp reports it: somebody began
// writing ("composing", with media "audio" while recording a voice note) or
// stopped ("paused"). It names a chat and a writer, never a message, and the
// timestamp is when the bridge heard it: the wire carries none.
type WebhookTyping struct {
	ConversationAddress string `json:"conversation_address"`
	SenderAddress       string `json:"sender_address"`
	State               string `json:"state"`
	Media               string `json:"media,omitempty"`
	Timestamp           string `json:"timestamp"`
}

// WebhookRoom is a chat's line about itself, a group's or a direct chat's: the
// name it wears, and a change as WhatsApp announced it. Only the address and
// the name are set on the subject a group was first seen with, which names the
// conversation and is no line.
//
// A group's change: Renamed marks Name as the subject just set and Was the one
// before, when the bridge knew it; Created a group made with the account in
// it, its founding roster Joined. Joined were added or came in, Left went out
// or were taken out, Promoted and Demoted gained or lost an admin seat. By made
// the change: absent when the joiner came in by the group's link (Reason
// "invite") and when WhatsApp itself did it. Description is the group's about
// text, "" when deleted; Announce whether only admins may send, Locked whether
// only admins may edit the group's info, Disappearing the message timer in
// seconds (0 is off, and a direct chat's timer rides here too), Approval
// whether joining needs an admin's yes. InviteLink is the link just reset,
// Deleted the group gone, Suspended and Unsuspended WhatsApp's own hand.
// Linked and Unlinked are groups tied to this one or cut from it, Type in
// WhatsApp's words (parent_group, the community it joined; sub_group;
// sibling_group). Picture is "set" or "removed". Unknown names, by tag, a change
// whatsmeow could not read, so none passes in silence.
//
// Pinned is a message pinned in the chat for everyone in it, false when it is
// unpinned, Until when the pin lapses, as its pinner chose. Message names the
// message a pin, or a star of the account's View, is of: its external id.
//
// Call is a call in the chat: started (a group call), ended, missed or
// rejected, its kind and, once ended, its length. View is how the account's
// own app shows the chat, changed on the phone; nobody else in it sees that.
//
// Timestamp is when the change happened. Muted and Archived are the chat's
// marks then, as on a message, on every line but the one that archives or
// mutes the chat or lifts it: that line is the news of the silence, and a
// silenced line would hide it. A group's line carries what its messages say
// of the group: Members, how many are in it; Admin, the account an admin or
// super-admin there; Community, the name of the community it belongs to. A
// channel's line says Broadcast, as its posts do.
type WebhookRoom struct {
	Address      string        `json:"address"`
	Name         string        `json:"name,omitempty"`
	Renamed      bool          `json:"renamed,omitempty"`
	Was          string        `json:"was,omitempty"`
	Created      bool          `json:"created,omitempty"`
	Joined       []groupMember `json:"joined,omitempty"`
	Left         []groupMember `json:"left,omitempty"`
	Promoted     []groupMember `json:"promoted,omitempty"`
	Demoted      []groupMember `json:"demoted,omitempty"`
	By           *groupMember  `json:"by,omitempty"`
	Reason       string        `json:"reason,omitempty"`
	Description  *string       `json:"description,omitempty"`
	Announce     *bool         `json:"announce,omitempty"`
	Locked       *bool         `json:"locked,omitempty"`
	Disappearing *uint32       `json:"disappearing,omitempty"`
	Approval     *bool         `json:"approval,omitempty"`
	InviteLink   *string       `json:"invite_link,omitempty"`
	Deleted      bool          `json:"deleted,omitempty"`
	Suspended    bool          `json:"suspended,omitempty"`
	Unsuspended  bool          `json:"unsuspended,omitempty"`
	Linked       []roomLink    `json:"linked,omitempty"`
	Unlinked     []roomLink    `json:"unlinked,omitempty"`
	Picture      string        `json:"picture,omitempty"`
	Unknown      []string      `json:"unknown,omitempty"`
	Pinned       *bool         `json:"pinned,omitempty"`
	Message      string        `json:"message,omitempty"`
	Until        string        `json:"until,omitempty"`
	Call         *roomCall     `json:"call,omitempty"`
	View         *roomView     `json:"view,omitempty"`
	Timestamp    string        `json:"timestamp,omitempty"`
	Muted        bool          `json:"muted,omitempty"`
	Archived     bool          `json:"archived,omitempty"`
	Members      int           `json:"members,omitempty"`
	Admin        bool          `json:"admin,omitempty"`
	Community    string        `json:"community,omitempty"`
	Broadcast    bool          `json:"broadcast,omitempty"`
}

// roomLink is another group tied to this one.
type roomLink struct {
	Address string `json:"address"`
	Name    string `json:"name,omitempty"`
	Type    string `json:"type,omitempty"`
}

// roomCall is a call as the chat saw it: State started, ended, missed or
// rejected; Kind audio or video; Seconds from its answer to its end.
type roomCall struct {
	State   string `json:"state"`
	Kind    string `json:"kind,omitempty"`
	Seconds int    `json:"seconds,omitempty"`
}

// roomView is the account's own view of a chat, each field present only when
// it moved: archived, muted (Until when the mute ends, if it does), pinned to
// the top, read or unread, cleared, deleted from the list, the peer blocked,
// locked behind the phone's lock, a favorite, the Business labels put on or
// taken off, and a message in it starred or unstarred — its own bookmark,
// the line's Message naming it.
type roomView struct {
	Archived *bool       `json:"archived,omitempty"`
	Muted    *bool       `json:"muted,omitempty"`
	Until    string      `json:"until,omitempty"`
	Pinned   *bool       `json:"pinned,omitempty"`
	Read     *bool       `json:"read,omitempty"`
	Cleared  bool        `json:"cleared,omitempty"`
	Deleted  bool        `json:"deleted,omitempty"`
	Blocked  *bool       `json:"blocked,omitempty"`
	Locked   *bool       `json:"locked,omitempty"`
	Favorite *bool       `json:"favorite,omitempty"`
	Labels   *roomLabels `json:"labels,omitempty"`
	Starred  *bool       `json:"starred,omitempty"`
}

type roomLabels struct {
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
}

type WebhookMessage struct {
	ExternalID string `json:"external_id"`
	// The chat itself: group JID, or the peer's canonical number for direct
	// chats. Maps straight to messages.conversation_address.
	ConversationAddress string `json:"conversation_address"`
	// The contact who authored the message (group participant, or the DM
	// peer). Empty when the account itself spoke (echoes, history) — the
	// authorship marker OpenBSP branches on.
	SenderAddress string `json:"sender_address,omitempty"`
	// Who the addresses are, denormalized onto every message: SenderName is
	// what this account calls the author (address book first, pushname
	// otherwise), ConversationName the group's subject or — for a direct
	// chat — the peer's name. Both empty when nobody has ever named them,
	// and both absent for the account's own messages, which need no name.
	// A consumer keeping its own contact entity (the contacts/rooms feeds
	// below) can ignore these; one without a directory needs them, since
	// the pushname is otherwise knowable only while the sender is speaking.
	SenderName       string `json:"sender_name,omitempty"`
	ConversationName string `json:"conversation_name,omitempty"`
	// SenderName came from the account's address book — the ACCOUNT's word for
	// the author, not the author's own. A pushname or a business name is the
	// sender's to choose; a saved name is the principal's, and the consumer
	// renders whose word it reads.
	SenderSaved bool `json:"sender_saved,omitempty"`
	// What a group's message says of the group when it arrived: how many
	// members it has, whether the account is an admin or super-admin there,
	// and the name of the community it belongs to. Absent on every other
	// chat, and while the bridge cannot read the group.
	ConversationMembers   int    `json:"conversation_members,omitempty"`
	ConversationAdmin     bool   `json:"conversation_admin,omitempty"`
	ConversationCommunity string `json:"conversation_community,omitempty"`
	// A channel's post: the chat is a broadcast, the fact a rule's
	// watch_only.broadcast judges.
	ConversationBroadcast bool           `json:"conversation_broadcast,omitempty"`
	Content               MessageContent `json:"content"`
	// Omitted for live messages (arms OpenBSP automation via the pending
	// default); explicit for history/echoes so they stay inert.
	Status    map[string]any `json:"status,omitempty"`
	Timestamp string         `json:"timestamp"`
	// The chat's state when this message arrived, from the phone-synced
	// settings store (whatsmeow app state — the account's own mute/archive).
	// Stamped per message, the same denormalization as names: an unmute
	// reaches messages from the next one on, never retroactively. Live
	// traffic only — history rides the batch's History flag, which already
	// silences the whole import.
	Muted    bool `json:"muted,omitempty"`
	Archived bool `json:"archived,omitempty"`
}

type WebhookStatus struct {
	ExternalID          string         `json:"external_id"`
	ConversationAddress string         `json:"conversation_address"`
	Status              map[string]any `json:"status"`
}

// WebhookContact is a pushname courtesy: the name a person goes by on the
// wire, a cache hint for a consumer that keeps one.
type WebhookContact struct {
	Address string         `json:"address"`
	Extra   map[string]any `json:"extra,omitempty"`
}

type WebhookEdit struct {
	// The edit's OWN protocol-message id (namespaced like any message id), so the
	// consumer can log the edit as a first-class event; the original keeps its row.
	ExternalID          string `json:"external_id,omitempty"`
	OriginalMessageID   string `json:"original_message_id"`
	ConversationAddress string `json:"conversation_address,omitempty"`
	SenderAddress       string `json:"sender_address,omitempty"`
	Text                string `json:"text"`
	// Who the new text names: an edit is where an @name most often arrives, the
	// half-typed original having had none.
	Mentions  []Mention `json:"mentions,omitempty"`
	Timestamp string    `json:"timestamp"`
	// The chat's state on arrival (see WebhookMessage) — an edit is its own
	// event, so it carries the state too: else an edit in a muted chat would
	// wake what the chat cannot. The group's facts ride for the same reason.
	Muted                 bool   `json:"muted,omitempty"`
	Archived              bool   `json:"archived,omitempty"`
	ConversationMembers   int    `json:"conversation_members,omitempty"`
	ConversationAdmin     bool   `json:"conversation_admin,omitempty"`
	ConversationCommunity string `json:"conversation_community,omitempty"`
	ConversationBroadcast bool   `json:"conversation_broadcast,omitempty"`
}

type WebhookRevoke struct {
	ExternalID          string `json:"external_id,omitempty"` // the revoke's own id (see WebhookEdit)
	OriginalMessageID   string `json:"original_message_id"`
	ConversationAddress string `json:"conversation_address,omitempty"`
	SenderAddress       string `json:"sender_address,omitempty"`
	Timestamp           string `json:"timestamp"`
}

// MessageContent is a v1 content Part: TextPart (type "text", kinds
// text/reaction), FilePart (type "file", Text carries the caption), or
// DataPart (type "data", payload in Data, in the Cloud API service's shapes
// where it has one). A message the bridge cannot read is the DataPart kind
// "unsupported", Data {type} naming its kind (kinds.go).
//
// Outbound, three data kinds act on a message already sent rather than carrying
// content of their own, each naming its referent in ReMessageID: "reaction"
// (Data {action, unicode} — a removal is the empty reaction), "edit" (the
// replacement body in Text) and "revoke".
type MessageContent struct {
	Version     string          `json:"version"`
	Type        string          `json:"type"`
	Kind        string          `json:"kind"`
	Text        string          `json:"text,omitempty"`
	File        *FilePayload    `json:"file,omitempty"`
	Data        json.RawMessage `json:"data,omitempty"`
	ReMessageID string          `json:"re_message_id,omitempty"`
	Forwarded   bool            `json:"forwarded,omitempty"`
	Mentions    []Mention       `json:"mentions,omitempty"`
}

// Mention is a soft reference to who the text calls out. Address is the
// participant's canonical digits, and the inline "@digits" in Text is in
// that same namespace both ways — the bridge translates to and from the
// chat's wire namespace (LID or phone), so OpenBSP only ever sees canonical
// addresses. Name is the display text a composer used ("@Ana"), which
// outbound sends substitute back to @digits. AgentID is OpenBSP's
// member-space key and passes through untouched.
type Mention struct {
	Address string `json:"address,omitempty"`
	AgentID string `json:"agent_id,omitempty"`
	Name    string `json:"name,omitempty"`
}

// LocationData mirrors the Cloud API location object used by the
// 'whatsapp' service, so both services share one DataPart shape.
type LocationData struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
	Name      string  `json:"name,omitempty"`
	Address   string  `json:"address,omitempty"`
}

// PollData is a poll as its author wrote it (DataPart kind "poll"). The Cloud
// API has no polls, so the shape is ours: SelectableCount is how many options
// one voter may pick, 0 meaning any number of them.
type PollData struct {
	Question        string   `json:"question"`
	Options         []string `json:"options"`
	SelectableCount uint32   `json:"selectable_count"`
}

// PollVoteData is one voter's choice on a poll (DataPart kind "poll_vote", its
// re_message_id the poll). It replaces that voter's earlier choice; Selected
// empty is the vote withdrawn. The question rides along so the row reads on
// its own, and Results is the poll as it stands with this vote counted.
type PollVoteData struct {
	Question string       `json:"question"`
	Selected []string     `json:"selected"`
	Results  []PollResult `json:"results,omitempty"`
}

// PollResult is one option's tally: who picks it now, by address, in the order
// they voted. Only votes the bridge saw are counted — live since it saw the poll,
// or carried by the history import that brought it.
type PollResult struct {
	Option string   `json:"option"`
	Votes  int      `json:"votes"`
	Voters []string `json:"voters"`
}

// ContactData mirrors the Cloud API contacts object (subset).
type ContactData struct {
	Name struct {
		FormattedName string `json:"formatted_name"`
		FirstName     string `json:"first_name,omitempty"`
		LastName      string `json:"last_name,omitempty"`
		MiddleName    string `json:"middle_name,omitempty"`
		Prefix        string `json:"prefix,omitempty"`
		Suffix        string `json:"suffix,omitempty"`
	} `json:"name"`
	Phones []struct {
		Phone string `json:"phone"`
		WaID  string `json:"wa_id,omitempty"`
		Type  string `json:"type,omitempty"`
	} `json:"phones,omitempty"`
}

// FilePayload describes a medium. A FilePart always carries a URI; a
// media_placeholder carries the same struct with the URI omitted, which is
// the whole of what it is saying.
type FilePayload struct {
	MimeType string `json:"mime_type"`
	URI      string `json:"uri,omitempty"`
	Name     string `json:"name,omitempty"`
	Size     int64  `json:"size,omitempty"`
}

// ResponseError is a receiver that answered, and not with a success: Status
// is what the outbox reads to tell a refusal from a blip.
type ResponseError struct {
	Path   string
	Status int
}

func (e *ResponseError) Error() string {
	return fmt.Sprintf("openbsp %s responded %d", e.Path, e.Status)
}

func (o *OpenBSP) post(path string, body any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	return o.postJSON(path, payload)
}

func (o *OpenBSP) postJSON(path string, payload []byte) error {
	req, err := http.NewRequest(http.MethodPost, o.baseURL+path, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+o.token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := o.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		return &ResponseError{Path: path, Status: resp.StatusCode}
	}
	return nil
}

// quoteEscaper escapes a filename for a Content-Disposition, as multipart's
// own CreateFormFile does.
var quoteEscaper = strings.NewReplacer("\\", "\\\\", `"`, "\\\"")

// UploadMedia stores decrypted media bytes in OpenBSP storage via the
// connector webhook's /media route and returns the internal://media/... URI
// to reference in a FilePart. The bridge holds no storage credentials; the
// webhook (which has the service key) does the actual upload and enforces
// the size cap. The part carries the medium's own type, so the receiver
// names the bytes as what they are; a medium that says none goes as bytes.
func (o *OpenBSP) UploadMedia(session *Session, name, mimeType string, data []byte) (string, error) {
	return o.upload(session.Address, name, mimeType, data, "")
}

// UploadPicture stores a profile picture as UploadMedia stores a medium, in the
// receiver's folder for pictures: a profile holds its picture, where a message
// holds its media, and the receiver keeps each while its holder does.
func (o *OpenBSP) UploadPicture(session *Session, name, mimeType string, data []byte) (string, error) {
	return o.upload(session.Address, name, mimeType, data, "pictures")
}

// upload posts bytes to /media, in folder when one is named.
func (o *OpenBSP) upload(organizationAddress, name, mimeType string, data []byte, folder string) (string, error) {
	var around bytes.Buffer // the form but the bytes, which go between its two halves as they are
	form := multipart.NewWriter(&around)

	filename := name
	if filename == "" {
		filename = "file"
	}
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	header := make(textproto.MIMEHeader)
	header.Set("Content-Disposition", fmt.Sprintf(
		`form-data; name="file"; filename="%s"`, quoteEscaper.Replace(filename),
	))
	header.Set("Content-Type", mimeType)
	if _, err := form.CreatePart(header); err != nil {
		return "", err
	}
	before := around.Len()
	if name != "" {
		if err := form.WriteField("name", name); err != nil {
			return "", err
		}
	}
	if err := form.WriteField("organization_address", organizationAddress); err != nil {
		return "", err
	}
	if folder != "" {
		if err := form.WriteField("folder", folder); err != nil {
			return "", err
		}
	}
	if err := form.Close(); err != nil {
		return "", err
	}

	// A receiver may take its time, and one that takes nothing is let go: the bytes, and
	// the room they have, are held until it answers.
	most := mediaUploadTimeout(len(data))
	ctx, done := context.WithTimeout(context.Background(), most)
	defer done()
	ctx, cancel := context.WithCancelCause(ctx)
	watch := watchStall(cancel, UPLOAD_STALL)
	defer watch.stop()

	req, err := http.NewRequestWithContext(
		ctx, http.MethodPost, o.baseURL+"/whatsapp-web-webhook/media", http.NoBody,
	)
	if err != nil {
		return "", err
	}
	req.ContentLength = int64(around.Len() + len(data))
	req.GetBody = func() (io.ReadCloser, error) {
		return sending{io.MultiReader(
			bytes.NewReader(around.Bytes()[:before]), bytes.NewReader(data), bytes.NewReader(around.Bytes()[before:]),
		), watch, most}, nil
	}
	req.Body, _ = req.GetBody()
	req.Header.Set("Authorization", "Bearer "+o.token)
	req.Header.Set("Content-Type", form.FormDataContentType())

	resp, err := o.mediaHTTP.Do(req)
	if err != nil {
		return "", ofStall(ctx, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		// Include the body: a 402 carries the billing-cap reason (e.g.
		// "Usage limit reached for storage"), which ends up verbatim in the
		// message's status.errors for the org to see.
		reason, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return "", fmt.Errorf(
			"media upload responded %d: %s", resp.StatusCode,
			strings.TrimSpace(string(reason)),
		)
	}

	var result struct {
		URI string `json:"uri"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}
	return result.URI, nil
}

// SessionEvent notifies whatsapp-web-management of a lifecycle change; the
// management function owns all onboarding-related DB writes. `connected` is
// posted on pairing (extra.device_jid) and on every reconnect (no extra);
// `disconnected` when a paired session's socket drops, which whatsmeow mends
// by itself, the pair bracketing the outage; `temporary_ban` when WhatsApp
// bars the number for a while (extra: code, expire in seconds when it says);
// `replaced` when another connection took the session over; `client_outdated`
// when WhatsApp refuses this whatsmeow until the bridge is upgraded; `profile`
// with what WhatsApp shows of the account itself (extra.profile, a person's
// profile's shape), read when the session connects, daily, and when WhatsApp
// says its picture or about changed. A word names its session both ways:
// Session and Owner for contract 2, OrganizationID and Address for contract 1
// (Session.word).
type SessionEvent struct {
	Event          string `json:"event"` // connected | disconnected | logged_out | temporary_ban | replaced | client_outdated | profile
	Session        string `json:"session"`
	Owner          string `json:"owner"`
	OrganizationID string `json:"organization_id"`
	Address        string `json:"address"`
	// Empty for the org's shared inbox; set for a personal session.
	AgentID string         `json:"agent_id,omitempty"`
	Extra   map[string]any `json:"extra,omitempty"`
}

func (o *OpenBSP) PostSessionEvent(event SessionEvent) error {
	return o.post("/whatsapp-web-management/sessions/events", event)
}
