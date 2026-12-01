package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

type SimpleQueueType string

const (
	Durable   SimpleQueueType = "durable"
	Transient SimpleQueueType = "transient"
)

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	payload, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("Marshaling payload: %v", err)
	}
	err = ch.PublishWithContext(context.Background(), exchange, key, false, false, amqp.Publishing{ContentType: "application/json", Body: payload})
	if err != nil {
		return fmt.Errorf("Publishing message to the exchange: %v", err)
	}
	return nil
}

func DeclareAndBind(
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType, // SimpleQueueType is an "enum" type I made to represent "durable" or "transient"
) (*amqp.Channel, amqp.Queue, error) {
	ampqChan, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, err
	}
	q, err := ampqChan.QueueDeclare(queueName, queueType == "durable", queueType == "transient", queueType == "transient", false, nil)
	if err != nil {
		ampqChan.Close()
		return nil, amqp.Queue{}, err
	}
	err = ampqChan.QueueBind(queueName, key, exchange, false, nil)
	if err != nil {
		ampqChan.Close()
		return nil, amqp.Queue{}, err
	}
	return ampqChan, q, nil
}

func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType, // an enum to represent "durable" or "transient"
	handler func(T),
) error {
	amqpChan, queue, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return fmt.Errorf("Declare and bind the queue %v: %v", queueName, err)
	}
	deliveryChan, err := amqpChan.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("Delivering messages through the queue %v: %v", queueName, err)
	}
	go func() {
		for msg := range deliveryChan {
			var val T
			err := json.Unmarshal(msg.Body, &val)
			if err != nil {
				log.Printf("Unmarshalling message %v: %v", msg, err)
				if err := msg.Nack(false, false); err != nil {
					log.Printf("Rejecting message: %v", err)
				}
				continue
			}
			handler(val)
			err = msg.Ack(false)
			if err != nil {
				log.Printf("Acknowledging message: %v", err)
			}
		}
	}()
	return nil
}
