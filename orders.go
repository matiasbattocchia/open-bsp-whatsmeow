package main

import (
	"context"
	"strconv"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

// OrderData mirrors the Cloud API's order (DataPart kind "order"), so an order
// reads the same from either WhatsApp service. Text is the buyer's note. An item's
// Name is what the Cloud API leaves to a catalog lookup; WhatsApp Web says it.
type OrderData struct {
	CatalogID    string      `json:"catalog_id"`
	ProductItems []OrderItem `json:"product_items"`
	Text         string      `json:"text"`
}

type OrderItem struct {
	ProductRetailerID string `json:"product_retailer_id"`
	Name              string `json:"name,omitempty"`
	Quantity          string `json:"quantity"`
	ItemPrice         string `json:"item_price"`
	Currency          string `json:"currency"`
}

// GroupInviteData is an invitation to join a group (DataPart kind "group_invite"),
// sent in a chat by one of its admins: Group the group's address, Code what
// accepting it takes, Expires when it stops working. Its caption rides as the
// part's text.
type GroupInviteData struct {
	Group   string `json:"group"`
	Name    string `json:"name,omitempty"`
	Code    string `json:"code"`
	Expires string `json:"expires,omitempty"`
}

// orderPart reads an order. The message itself says only how many items and what
// they total; the items are fetched with the token it carries. An order whose
// items cannot be fetched reads as an unsupported order.
func (m *Manager) orderPart(session *Session, order *waE2E.OrderMessage) *MessageContent {
	if session.Client == nil {
		return unsupportedPart("order")
	}
	details, err := session.Client.GetOrderDetails(context.Background(), order.GetOrderID(), order.GetToken())
	if err != nil {
		m.log.Warnf("Order %s: fetch its items failed: %v", order.GetOrderID(), err)
		return unsupportedPart("order")
	}
	data, total := orderData(order, details)
	if want := order.GetTotalAmount1000(); want > 0 && total != want {
		m.log.Warnf("Order %s: its items add up to %d thousandths, the order says %d",
			order.GetOrderID(), total, want)
	}
	part, err := dataPart("order", data)
	if err != nil {
		m.log.Errorf("Encode order %s failed: %v", order.GetOrderID(), err)
		return unsupportedPart("order")
	}
	return part
}

// orderData is an order in the Cloud API's shape, and what its items add up to.
// WhatsApp prices in thousandths of the currency, as the order's total says.
func orderData(order *waE2E.OrderMessage, details *types.OrderDetails) (data OrderData, total int64) {
	data = OrderData{
		CatalogID:    details.CatalogID,
		ProductItems: make([]OrderItem, 0, len(details.Products)),
		Text:         order.GetMessage(),
	}
	for _, product := range details.Products {
		currency := product.Currency
		if currency == "" {
			currency = details.Price.Currency
		}
		data.ProductItems = append(data.ProductItems, OrderItem{
			ProductRetailerID: product.ID,
			Name:              product.Name,
			Quantity:          strconv.Itoa(product.Quantity),
			ItemPrice:         strconv.FormatFloat(float64(product.Price)/1000, 'f', -1, 64),
			Currency:          currency,
		})
		total += product.Price * int64(product.Quantity)
	}
	return data, total
}

// groupInvitePart reads an invitation to join a group.
func groupInvitePart(invite *waE2E.GroupInviteMessage) (*MessageContent, error) {
	data := GroupInviteData{
		Group: invite.GetGroupJID(),
		Name:  invite.GetGroupName(),
		Code:  invite.GetInviteCode(),
	}
	if expires := invite.GetInviteExpiration(); expires > 0 {
		data.Expires = time.Unix(expires, 0).UTC().Format(time.RFC3339)
	}
	part, err := dataPart("group_invite", data)
	if err != nil {
		return nil, err
	}
	part.Text = whatsappToMarkdown(invite.GetCaption())
	return part, nil
}
