package pubsub

import (
	"context"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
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
