package main

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/sirupsen/logrus"
)

// amqpURL builds the broker URL from AMQP_URL, or from the same MQ* variables
// the websocket broker uses.
func amqpURL() (string, error) {
	if v := strings.TrimSpace(os.Getenv("AMQP_URL")); v != "" {
		return v, nil
	}
	host := env("MQHOST", "localhost:5672")
	vhost := env("MQVHOST", "/")
	user := env("MQUSER", "guest")
	pass := env("MQPASS", "guest")

	u := url.URL{Scheme: "amqp", Host: host}
	if vhost == "/" || vhost == "" {
		u.Path = "/"
	} else {
		u.Path = "/" + strings.TrimPrefix(vhost, "/")
	}
	u.User = url.UserPassword(user, pass)
	return u.String(), nil
}

// Publisher fans one snapshot out to every bound consumer. One message carries
// the whole capture (one Arrow IPC stream, every row), so a consumer never sees
// half a cross-section.
type Publisher struct {
	mu       sync.Mutex
	url      string
	exchange string
	conn     *amqp.Connection
	ch       *amqp.Channel
	log      *logrus.Logger
}

func NewPublisher(url, exchange string, log *logrus.Logger) *Publisher {
	return &Publisher{url: url, exchange: exchange, log: log}
}

func (p *Publisher) ensureLocked() error {
	if p.ch != nil && !p.ch.IsClosed() {
		return nil
	}
	if p.conn != nil && !p.conn.IsClosed() {
		_ = p.conn.Close()
	}
	conn, err := amqp.DialConfig(p.url, amqp.Config{Properties: amqp.Table{"connection_name": "broker-massive-snapshots"}})
	if err != nil {
		return fmt.Errorf("dial rabbitmq: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("open channel: %w", err)
	}
	if err := ch.ExchangeDeclare(p.exchange, "topic", true, false, false, false, nil); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("declare %s: %w", p.exchange, err)
	}
	p.conn, p.ch = conn, ch
	return nil
}

func (p *Publisher) Publish(ctx context.Context, underlying string, snapshotNS int64, body []byte, rows int64) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := p.ensureLocked(); err != nil {
		return err
	}
	routingKey := "options.chain." + underlying
	msg := amqp.Publishing{
		ContentType:  "application/vnd.apache.arrow.stream",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Unix(0, snapshotNS).UTC(),
		MessageId:    fmt.Sprintf("%s-%d", underlying, snapshotNS),
		Type:         "option_chain_snapshot",
		AppId:        "broker-massive",
		Headers: amqp.Table{
			"dataset":        "option_chain_snapshot",
			"underlying":     underlying,
			"snapshot_ts_ns": snapshotNS,
			"rows":           rows,
			"schema_version": schemaVersion,
		},
		Body: body,
	}
	err := p.ch.PublishWithContext(ctx, p.exchange, routingKey, false, false, msg)
	if err == nil {
		return nil
	}

	// A channel dies with its connection; retry once on a fresh one.
	p.log.WithError(err).Warn("snapshot publish failed; reconnecting")
	if p.ch != nil {
		_ = p.ch.Close()
	}
	if p.conn != nil {
		_ = p.conn.Close()
	}
	p.ch, p.conn = nil, nil
	if err := p.ensureLocked(); err != nil {
		return err
	}
	return p.ch.PublishWithContext(ctx, p.exchange, routingKey, false, false, msg)
}

func (p *Publisher) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ch != nil {
		_ = p.ch.Close()
		p.ch = nil
	}
	if p.conn != nil {
		_ = p.conn.Close()
		p.conn = nil
	}
}
