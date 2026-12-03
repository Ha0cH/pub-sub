package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	fmt.Println("Starting Peril server...")

	connectionString := "amqp://guest:guest@localhost:5672/"
	connection, err := amqp.Dial(connectionString)
	if err != nil {
		log.Fatalf("Connecting to RabbitMQ server: %v", err)
	}
	defer connection.Close()
	fmt.Println("Connected to RabbitMQ server!")
	amqpChan, err := connection.Channel()
	if err != nil {
		log.Printf("Creating a channel in RabbitMQ connection: %v", err)
		return
	}
	defer amqpChan.Close()

	err = pubsub.SubscribeGob(connection, routing.ExchangePerilTopic, routing.GameLogSlug, routing.GameLogSlug+".*", pubsub.Durable, handlerGameLogs)
	if err != nil {
		log.Printf("Subscribing to game log queue: %v", err)
		return
	}
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	defer signal.Stop(signalChan)

	gamelogic.PrintServerHelp()

	inputChan := make(chan []string)

	go func() {
		for {
			inputChan <- gamelogic.GetInput()
		}
	}()

	for {
		select {
		case <-signalChan:
			fmt.Println("\nShutting down...")
			return

		case playerInput := <-inputChan:
			if len(playerInput) == 0 {
				continue
			}
			switch playerInput[0] {
			case "pause":
				fmt.Println("Sending a pause message")
				err = pubsub.PublishJSON(
					amqpChan,
					routing.ExchangePerilDirect,
					routing.PauseKey,
					routing.PlayingState{IsPaused: true},
				)
				if err != nil {
					log.Printf("Publishing message: %v", err)
				}

			case "resume":
				fmt.Println("Sending a resume message")
				err = pubsub.PublishJSON(
					amqpChan,
					routing.ExchangePerilDirect,
					routing.PauseKey,
					routing.PlayingState{IsPaused: false},
				)
				if err != nil {
					log.Printf("Publishing message: %v", err)
				}

			case "quit":
				fmt.Println("\nExiting...")
				return
			default:
				fmt.Println("Command unknown")
			}
		}
	}

}
