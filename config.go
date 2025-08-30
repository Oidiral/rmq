package rabbitmq_connector

import (
	"errors"
	"fmt"

	"github.com/Oidiral/rmq/consts"
	amqp "github.com/rabbitmq/amqp091-go"
)

const defaultPublisherTimeout int = 5
const defaultRetryTTL int = 30

var ErrExchgTypeUnknown = errors.New("unknown exchange type")

var bindingPostfix = map[string]string{
	amqp.ExchangeDirect:  consts.BDirect,
	amqp.ExchangeFanout:  consts.BFanout,
	amqp.ExchangeTopic:   consts.BTopic,
	amqp.ExchangeHeaders: consts.BHeaders,
}
var exchangePostfix = map[string]string{
	amqp.ExchangeDirect:  consts.ExDirect,
	amqp.ExchangeFanout:  consts.ExFanout,
	amqp.ExchangeTopic:   consts.ExTopic,
	amqp.ExchangeHeaders: consts.ExHeaders,
}

type ExchangeConfig struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

func (cfg *ExchangeConfig) Validate() error {
	if cfg.Name == "" {
		return errors.New("name is empty")
	}

	switch cfg.Type {
	case amqp.ExchangeDirect,
		amqp.ExchangeFanout,
		amqp.ExchangeTopic,
		amqp.ExchangeHeaders:
	case "":
		cfg.Type = amqp.ExchangeDirect
	default:
		return fmt.Errorf("%w: %s", ErrExchgTypeUnknown, cfg.Type)
	}

	return nil
}

type RetryConfig struct {
	Enabled bool `json:"enabled"`
}

// ConsumerConfig Конфиг консьюмера
type ConsumerConfig struct {
	// Name - consumer name
	Name string `json:"name"`
	// Queue - queue name
	Queue string `json:"queue"`
	// PrefetchCount - number of messages to prefetch
	// 0 - unlimited
	// 1 - one by one
	// >1 - number of messages to prefetch
	// Default: 1
	PrefetchCount int `json:"prefetch_count"`
	// Exchange - exchange name
	Exchange ExchangeConfig `json:"exchange"`
	// BindingKey - routing key
	BindingRoute string `json:"binding_route"`
	// Retry - retry config
	Retry RetryConfig `json:"retry"`

	// Declare - if true, will create queue and exchange if not exists
	Declare bool `json:"declare"`
}

func (cfg *ConsumerConfig) Validate() error {
	if cfg.Name == "" {
		return errors.New("name is empty")
	}
	if cfg.Queue == "" {
		return errors.New("queue is empty")
	}

	if err := cfg.Exchange.Validate(); err != nil {
		return err
	}

	if cfg.Exchange.Type != amqp.ExchangeFanout && cfg.BindingRoute == "" {
		return errors.New("binding route is empty")
	}

	if cfg.PrefetchCount == 0 {
		cfg.PrefetchCount = 1
	}

	return nil
}

// Конфиг издателя
type PublisherConfig struct {
	Exchange ExchangeConfig `json:"exchange"`
	/*
		Route - маршрут по которому отправлять сообщения, зависит от типа exchange
		например для:
			- direct: routing_key_name
			- header: some-h=someval,another-h=another_value
			...
	*/
	Route string `json:"route"`

	PublisherTimeout int    `json:"publisher_timeout"`
	Confirm          bool   `json:"confirm"`
	Mondatory        bool   `json:"mondatory"`
	Name             string `json:"name"`
	Declare          bool   `json:"declare"`
}

func (cfg *PublisherConfig) Validate() error {
	if cfg.Name == "" {
		return errors.New("name is required")
	}

	if err := cfg.Exchange.Validate(); err != nil {
		return fmt.Errorf("exchange: %w", err)
	}

	if cfg.PublisherTimeout == 0 {
		cfg.PublisherTimeout = defaultPublisherTimeout
	}

	return nil

}

func FullExchangeName(exc *ExchangeConfig) string {
	return exc.Name + "." + exchangePostfix[exc.Type]
}

func FullDlxExchangeName(exc *ExchangeConfig) string {
	return FullExchangeName(exc) + "." + consts.ExDlx
}
