package rabbitmq_connector

import (
	"context"
	"errors"
	"fmt"

	"github.com/Oidiral/rmq/consts"
	amqp "github.com/rabbitmq/amqp091-go"
)

type RMQConsumer interface {
	Deliveries() <-chan amqp.Delivery
}

type Consumer struct {
	cfg        *ConsumerConfig
	amqpCh     *amqp.Channel
	deliveries chan amqp.Delivery
	ctx        context.Context
}

func NewConsumer(ctx context.Context, conn *Connection, cfg *ConsumerConfig) (RMQConsumer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("consumer config validate: %w", err)
	}

	if conn == nil {
		return nil, errors.New("connection doesn't exist (nil)")
	}

	var amqpCh *amqp.Channel

	if aCh, err := conn.channel(); err != nil {
		return nil, fmt.Errorf("open channel: %w", err)
	} else {
		amqpCh = aCh
		if err := amqpCh.Qos(cfg.PrefetchCount, 0, false); err != nil {
			return nil, fmt.Errorf("qos channel: %w", err)
		}
	}

	c := Consumer{
		amqpCh:     amqpCh,
		cfg:        cfg,
		ctx:        ctx,
		deliveries: make(chan amqp.Delivery),
	}

	if cfg.Declare {
		// декларирование всех необходимых сущностей
		if err := c.declare(); err != nil {
			return nil, fmt.Errorf("declare fail: %w", err)
		}
	}

	deliveries, err := c.amqpCh.Consume(
		c.queueName(), // name
		c.cfg.Name,    // consumerTag,
		false,         // autoAck
		false,         // exclusive
		false,         // noLocal
		false,         // noWait
		nil,           // arguments
	)
	if err != nil {
		return nil, fmt.Errorf("consume: %w", err)
	}

	go c.consumerLoop(deliveries)

	return &c, nil
}

func (c *Consumer) Deliveries() <-chan amqp.Delivery {
	return c.deliveries
}

func (c *Consumer) declare() error {
	exName := FullExchangeName(&c.cfg.Exchange)
	exDlxName := FullDlxExchangeName(&c.cfg.Exchange)

	qName := c.queueName()

	qRetryName := c.queueName() + "." + consts.QRetry

	if err := c.amqpCh.ExchangeDeclare(
		exName,
		c.cfg.Exchange.Type,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return fmt.Errorf("exchange declare: %w", err)
	}

	// dead letter queue
	if err := c.amqpCh.ExchangeDeclare(
		exDlxName,
		c.cfg.Exchange.Type,
		true,
		false,
		false,
		false,
		nil,
	); err != nil {
		return fmt.Errorf("dlx declare: %w", err)
	}

	queue, err := c.amqpCh.QueueDeclare(
		qName,
		true,
		false,
		false,
		false,
		amqp.Table{
			"x-dead-letter-exchange":    exDlxName,
			"x-dead-letter-routing-key": c.cfg.BindingRoute,
			amqp.QueueTypeArg:           amqp.QueueTypeClassic,
		},
	)
	if err != nil {
		return fmt.Errorf("queue declare: %w", err)
	}

	if c.cfg.Retry.Enabled {
		var err error
		_, err = c.amqpCh.QueueDeclare(
			qRetryName,
			true,
			false,
			false,
			false,
			amqp.Table{
				"x-dead-letter-exchange":    exDlxName,
				"x-dead-letter-routing-key": c.cfg.BindingRoute,
				amqp.QueueTypeArg:           amqp.QueueTypeClassic,
			},
		)
		if err != nil {
			return fmt.Errorf("queue declare: %w", err)
		}
	}

	if err := c.amqpCh.QueueBind(
		queue.Name,
		c.cfg.BindingRoute,
		exName,
		false,
		nil); err != nil {
		return fmt.Errorf("queue bind: %w", err)
	}

	if err := c.amqpCh.QueueBind(
		qRetryName,
		c.cfg.BindingRoute,
		exDlxName,
		false,
		nil); err != nil {
		return fmt.Errorf("queue bind: %w", err)
	}
	return nil
}

func (c *Consumer) queueName() string {
	return c.cfg.Queue + "." + bindingPostfix[c.cfg.Exchange.Type]
}

func (c *Consumer) close() error {
	defer close(c.deliveries)
	return c.amqpCh.Cancel(c.cfg.Name, false)
}

func (c *Consumer) consumerLoop(deliveries <-chan amqp.Delivery) {
Loop:
	for {
		select {
		case <-c.amqpCh.NotifyClose(make(chan *amqp.Error)):
			c.close()
			break Loop
		case <-c.ctx.Done():
			c.close()
			break Loop
		case delivery, ok := <-deliveries:
			if !ok {
				c.close()
				break Loop
			}
			c.deliveries <- delivery
		}
	}
}
