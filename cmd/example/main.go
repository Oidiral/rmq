package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	rmqc "github.com/Oidiral/rmq"
)

var url = "amqp://user:user@localhost:5672/"

var exchange = "rmq-conn-exmp-ex"
var queue = "rmq-conn-exmp-queue"
var route = "rmq-conn-exmp-route"

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// канал о закрытии коннекта к реббиту
	rmqCloseCh := rmqc.NewCloseCh(1)
	go func() {
		err := <-rmqCloseCh
		fmt.Println("rmq err", err)
	}()

	// подключение к реббиту
	rmqConn := rmqc.NewConnection(ctx, url, rmqCloseCh)
	if err := rmqConn.Dial(); err != nil {
		log.Fatalf(err.Error())
	}

	// подключение консьюмера
	var err error
	consumer, err := rmqc.NewConsumer(ctx, rmqConn, &rmqc.ConsumerConfig{
		Name:         "rmq-conn-exmp-consumer",
		Queue:        queue,
		BindingRoute: route,
		Declare:      true,
		Retry: rmqc.RetryConfig{
			Enabled: true,
		},
		Exchange: rmqc.ExchangeConfig{
			Name: exchange,
		},
	})
	if err != nil {
		log.Fatalf(err.Error())
	}

	// чтение из консьюмера
	go func() {
		defer fmt.Println("consume end")
	Loop:
		for {
			select {
			case <-ctx.Done():
				fmt.Println("consume end ctx.Done")
				break Loop
			case d, ok := <-consumer.Deliveries():
				if !ok {
					fmt.Println("deliveries closed")
					break Loop
				}
				fmt.Println("delivery payload", string(d.Body))
				fmt.Println("delivery headers", d.Headers)
				fmt.Println("delivery correlation_id", d.CorrelationId)

				// d.Reject(false)
				d.Ack(false)
			}
		}

	}()

	// подключение паблишера
	publisher, err := rmqc.NewPublisher(ctx, rmqConn, &rmqc.PublisherConfig{
		Name:  "rmq-conn-exmp-publisher",
		Route: route,
		Exchange: rmqc.ExchangeConfig{
			Name: exchange,
		},
	})
	if err != nil {
		log.Fatalf(err.Error())
	}

	body, _ := json.Marshal(map[string]interface{}{"payload_key": "data"})
	// создание сообщения
	m := rmqc.Publishing{
		CorrelationId: "message_id_1",
		Headers: map[string]string{
			"some_header": "lala",
		},
		Body: body,
	}

	// отправка сообщения
	if err := publisher.Publish(ctx, &m); err != nil {
		log.Fatalf(err.Error())
	}

	// shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGINT, syscall.SIGTERM)

	<-sigCh

	if err := rmqConn.Close(); err != nil {
		log.Fatalf(err.Error())
	}

}
