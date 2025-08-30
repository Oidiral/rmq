package rabbitmq_connector

import (
	"context"
	"fmt"

	"github.com/Oidiral/rmq/consts"
	amqp "github.com/rabbitmq/amqp091-go"
)

func NewCloseCh(size int) chan *amqp.Error {
	return make(chan *amqp.Error, size)
}

type Connection struct {
	conn    *amqp.Connection
	url     string
	closeCh chan *amqp.Error
}

func NewConnection(ctx context.Context, url string, closeCh chan *amqp.Error) *Connection {
	return &Connection{
		url:     url,
		closeCh: closeCh,
	}
}

func (ch *Connection) Dial() error {
	if ch.conn != nil {
		return nil
	}

	conn, err := amqp.DialConfig(ch.url, amqp.Config{
		Heartbeat: consts.HeartbeatTimeout,
	})

	if err != nil {
		return err
	}
	conn.NotifyClose(ch.closeCh)

	ch.conn = conn
	return nil
}

func (ch *Connection) isClosed() bool {
	return ch.conn != nil && ch.conn.IsClosed()
}

func (ch *Connection) Close() error {
	return ch.conn.Close()
}

func (ch *Connection) channel() (*amqp.Channel, error) {
	if ch.isClosed() {
		return nil, fmt.Errorf("connection is closed")
	}
	return ch.conn.Channel()
}
