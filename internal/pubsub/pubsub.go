package pubsub

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

type SimpleQueueType string

const (
	Durable   SimpleQueueType = "durable"
	Transient SimpleQueueType = "transient"
)

type AcknowledgeType string

const (
	Ack         AcknowledgeType = "ack"
	NackRequeue AcknowledgeType = "nackRequeue"
	NackDiscard AcknowledgeType = "nackDiscard"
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
	q, err := ampqChan.QueueDeclare(queueName, queueType == "durable", queueType == "transient", queueType == "transient", false, amqp.Table{"x-dead-letter-exchange": "peril_dlx"})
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
	handler func(T) AcknowledgeType,
) error {
	amqpChan, queue, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return fmt.Errorf("Declare and bind the queue %v: %v", queueName, err)
	}
	deliveryChan, err := amqpChan.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		amqpChan.Close()
		return fmt.Errorf("Delivering messages through the queue %s: %v", queueName, err)
	}
	go func() {
		defer amqpChan.Close()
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
			acktype := handler(val)
			switch acktype {
			case Ack:
				log.Println("Acknowledging the message...")
				err = msg.Ack(false)
				if err != nil {
					log.Printf("Acknowledging message: %v", err)
				}
			case NackRequeue:
				log.Println("NackRequeuing the message...")
				err = msg.Nack(false, true)
				if err != nil {
					log.Printf("Nack and requeue message: %v", err)
				}
			case NackDiscard:
				log.Println("NackDiscarding the message...")
				err = msg.Nack(false, false)
				if err != nil {
					log.Printf("Nack and discard message: %v", err)
				}
			default:
				log.Printf("Unknown acknowledgement type: %v", acktype)
				if err := msg.Nack(false, false); err != nil {
					log.Printf("Rejecting message: %v", err)
				}
			}
		}
	}()
	return nil
}

func PublishGob[T any](ch *amqp.Channel, exchange, key string, val T) error {
	var buffer bytes.Buffer
	encoder := gob.NewEncoder(&buffer)
	err := encoder.Encode(val)
	if err != nil {
		return fmt.Errorf("Encoding val using gob: %v", err)
	}
	err = ch.PublishWithContext(context.Background(), exchange, key, false, false, amqp.Publishing{ContentType: "application/gob", Body: buffer.Bytes()})
	if err != nil {
		return fmt.Errorf("Publishing message to the exchange: %w", err)
	}
	return nil
}

func HelperPublishGameLog(ch *amqp.Channel, userName, msg string) error {
	gameLog := routing.GameLog{
		CurrentTime: time.Now(),
		Message:     msg,
		Username:    userName,
	}
	err := PublishGob(ch, routing.ExchangePerilTopic, routing.GameLogSlug+"."+userName, gameLog)
	if err != nil {
		return fmt.Errorf("Publishing gamelog: %w", err)
	}
	return nil
}

func SubscribeGob[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType, // an enum to represent "durable" or "transient"
	handler func(T) AcknowledgeType,
) error {
	amqpChan, queue, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return fmt.Errorf("Declare and bind the queue %v: %v", queueName, err)
	}

	err = amqpChan.Qos(10, 0, false)
	if err != nil {
		return fmt.Errorf("Setting up prefetch size: %w", err)
	}
	deliveryChan, err := amqpChan.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		amqpChan.Close()
		return fmt.Errorf("Delivering messages through the queue %s: %v", queueName, err)
	}
	go func() {
		defer amqpChan.Close()
		for msg := range deliveryChan {
			reader := bytes.NewReader(msg.Body)
			decoder := gob.NewDecoder(reader)
			var val T
			err := decoder.Decode(&val)
			if err != nil {
				log.Printf("Decoding gob message %v: %v", msg, err)
				if err := msg.Nack(false, false); err != nil {
					log.Printf("Rejecting message: %v", err)
				}
				continue
			}
			acktype := handler(val)
			switch acktype {
			case Ack:
				log.Println("Acknowledging the message...")
				err = msg.Ack(false)
				if err != nil {
					log.Printf("Acknowledging message: %v", err)
				}
			case NackRequeue:
				log.Println("NackRequeuing the message...")
				err = msg.Nack(false, true)
				if err != nil {
					log.Printf("Nack and requeue message: %v", err)
				}
			case NackDiscard:
				log.Println("NackDiscarding the message...")
				err = msg.Nack(false, false)
				if err != nil {
					log.Printf("Nack and discard message: %v", err)
				}
			default:
				log.Printf("Unknown acknowledgement type: %v", acktype)
				if err := msg.Nack(false, false); err != nil {
					log.Printf("Rejecting message: %v", err)
				}
			}
		}
	}()
	return nil
}
