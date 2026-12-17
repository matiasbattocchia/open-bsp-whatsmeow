package main

import (
	"context"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

// waWire is what the read family, the dispatch and intake's media ask of
// WhatsApp: the session's own client answers it, and a test answers in its place
// (Manager.wire).
type waWire interface {
	IsConnected() bool
	IsOnWhatsApp(ctx context.Context, phones []string) ([]types.IsOnWhatsAppResponse, error)
	GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error)
	GetProfilePictureInfo(ctx context.Context, jid types.JID, params *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error)
	SendMessage(ctx context.Context, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
	Download(ctx context.Context, msg whatsmeow.DownloadableMessage) ([]byte, error)

	// the account's groups, read whole (groups.go), and the writes on a group
	// (chatlist.go)
	GetJoinedGroups(ctx context.Context) ([]*types.GroupInfo, error)
	CreateGroup(ctx context.Context, req whatsmeow.ReqCreateGroup) (*types.GroupInfo, error)
	SetGroupName(ctx context.Context, jid types.JID, name string) error
	LeaveGroup(ctx context.Context, jid types.JID) error
	UpdateGroupParticipants(ctx context.Context, jid types.JID, changes []types.JID, action whatsmeow.ParticipantChange) ([]types.GroupParticipant, error)
}

// hasWire is whether the session has a way to WhatsApp at all: a test's, or a
// client of its own.
func (m *Manager) hasWire(session *Session) bool {
	return m.wire != nil || session.Client != nil
}

// linked is whether the session has its link to WhatsApp now.
func (m *Manager) linked(session *Session) bool {
	return m.hasWire(session) && m.wireOf(session).IsConnected()
}

// askOnWhatsApp is IsOnWhatsApp over the session's wire, within the account's
// limit for people (limits.go): a call that asks it nothing passes no limit.
func (m *Manager) askOnWhatsApp(session *Session) func(context.Context, []string) ([]types.IsOnWhatsAppResponse, error) {
	return func(ctx context.Context, phones []string) (found []types.IsOnWhatsAppResponse, err error) {
		err = m.limited(ctx, session, familyPeople, 0, func() (err error) {
			found, err = m.wireOf(session).IsOnWhatsApp(ctx, phones)
			return err
		})
		return found, err
	}
}

// wireOf is the session's way to WhatsApp.
func (m *Manager) wireOf(session *Session) waWire {
	if m.wire != nil {
		return m.wire(session)
	}
	return session.Client
}
