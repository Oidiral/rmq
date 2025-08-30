package rabbitmq_connector

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rabbitmq/amqp091-go"
	amqp "github.com/rabbitmq/amqp091-go"
)

type Publishing struct {
	Headers       map[string]string
	CorrelationId string // correlation identifier
	MessageId     string // message identifier
	UserId        string // creating user id - ex: "guest"
	// Expiration string // message expiration spec
	// Timestamp time.Time // message timestamp
	// Type string // message type name

	// The application-specific payload of the message
	Body []byte
}

type RMQPublisher interface {
	Publish(ctx context.Context, msg *Publishing) error
	PublishWithRoutingKey(ctx context.Context, msg *Publishing, routingKey string) error
}

type Publisher struct {
	cfg    *PublisherConfig
	amqpCh *amqp.Channel
	isOpen bool
}

func NewPublisher(ctx context.Context, conn *Connection, cfg *PublisherConfig) (RMQPublisher, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config validate: %w", err)
	}

	if conn == nil {
		return nil, errors.New("connection doesn't exist (nil)")
	}

	var amqpCh *amqp.Channel

	if aCh, err := conn.channel(); err != nil {
		return nil, fmt.Errorf("open channel: %w", err)
	} else {
		amqpCh = aCh
	}

	p := Publisher{
		amqpCh: amqpCh,
		cfg:    cfg,
		isOpen: true,
	}

	if cfg.Declare {
		if err := p.declareExchange(); err != nil {
			return nil, err
		}
	} else {
		if err := p.checkExchange(); err != nil {
			return nil, err
		}
	}

	go func() {
		select {
		case <-amqpCh.NotifyClose(make(chan *amqp091.Error)):
			p.close()
		case <-ctx.Done():
			p.close()
		}
	}()

	return &p, nil
}

func (p *Publisher) publishWithRoutingKey(ctx context.Context, msg *Publishing, routingKey string) error {
	if !p.isOpen {
		return fmt.Errorf("publisher closed")
	}

	pubCtx, _ := context.WithTimeout(ctx, time.Second*time.Duration(p.cfg.PublisherTimeout))

	headers := amqp.Table{}

	for k, v := range msg.Headers {
		headers[k] = v
	}
	return p.amqpCh.PublishWithContext(pubCtx, FullExchangeName(&p.cfg.Exchange), routingKey, false, false, amqp.Publishing{
		Headers:         headers,
		ContentType:     "application/json",
		ContentEncoding: "UTF-8",
		AppId:           p.cfg.Name,
		DeliveryMode:    amqp.Persistent,
		CorrelationId:   msg.CorrelationId,
		MessageId:       msg.MessageId,
		UserId:          msg.UserId,
		// Timestamp:    msg.Timestamp,
		// Type:         msg.Type,
		// Expiration:   msg.Expiration,
		Body: msg.Body,
	})
}

func (p *Publisher) Publish(ctx context.Context, msg *Publishing) error {
	return p.publishWithRoutingKey(ctx, msg, p.cfg.Route)
}

func (p *Publisher) PublishWithRoutingKey(ctx context.Context, msg *Publishing, routingKey string) error {
	return p.publishWithRoutingKey(ctx, msg, routingKey)
}

func (p *Publisher) close() error {
	p.isOpen = false
	return p.amqpCh.Close()
}

func (p *Publisher) checkExchange() error {
	// проверка существования exchange
	if err := p.amqpCh.ExchangeDeclarePassive(
		FullExchangeName(&p.cfg.Exchange),
		p.cfg.Exchange.Type,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return fmt.Errorf("check exchange: %w", err)
	}

	return nil
}

func (p *Publisher) declareExchange() error {
	if err := p.amqpCh.ExchangeDeclare(
		FullExchangeName(&p.cfg.Exchange),
		p.cfg.Exchange.Type,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return fmt.Errorf("declare exchange: %w", err)
	}

	return nil
}
