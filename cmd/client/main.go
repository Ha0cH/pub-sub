package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"time"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	fmt.Println("Starting Peril client...")
	connectionString := "amqp://guest:guest@localhost:5672/"
	connection, err := amqp.Dial(connectionString)
	if err != nil {
		log.Fatalf("Connecting to RabbitMQ server: %v", err)
	}
	defer connection.Close()
	fmt.Println("Connected to RabbitMQ server!")

	amqpChan, err := connection.Channel()
	if err != nil {
		log.Fatalf("Creating a channel in RabbitMQ connection: %v", err)
	}
	defer amqpChan.Close()

	userName, err := gamelogic.ClientWelcome()
	if err != nil {
		log.Printf("Player connecting: %v", err)
		return
	}

	gameState := gamelogic.NewGameState(userName)

	err = pubsub.SubscribeJSON(connection, routing.ExchangePerilDirect, routing.PauseKey+"."+userName, routing.PauseKey, pubsub.Transient, handlerPause(gameState))
	if err != nil {
		log.Printf("Subscribing a player pause queue: %v", err)
		return
	}

	err = pubsub.SubscribeJSON(connection, routing.ExchangePerilTopic, "army_moves."+userName, "army_moves.*", pubsub.Transient, handlerMove(gameState, amqpChan))
	if err != nil {
		log.Printf("Subscribing an army move queue: %v", err)
		return
	}

	err = pubsub.SubscribeJSON(connection, routing.ExchangePerilTopic, "war", routing.WarRecognitionsPrefix+".*", pubsub.Durable, handlerWar(gameState, amqpChan))
	if err != nil {
		log.Printf("Subscribing a war queue: %v", err)
		return
	}
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	defer signal.Stop(signalChan)

	inputChan := make(chan []string)
	go func() {
		for {
			inputChan <- gamelogic.GetInput()
		}
	}()

	for {
		select {
		case <-signalChan:
			fmt.Println("Shutting down...")
			return
		case playerInput := <-inputChan:
			if len(playerInput) == 0 {
				continue
			}
			switch playerInput[0] {
			case "spawn":
				err := gameState.CommandSpawn(playerInput)
				if err != nil {
					fmt.Printf("Spawn error: %v", err)
				}
			case "move":
				mv, err := gameState.CommandMove(playerInput)
				if err != nil {
					fmt.Printf("Move error: %v", err)
					continue
				}
				err = pubsub.PublishJSON(amqpChan, routing.ExchangePerilTopic, "army_moves."+userName, mv)
				if err != nil {
					fmt.Printf("Publishing move: %v", err)
					continue
				}
				fmt.Println("The move was published successfully.")
			case "status":
				gameState.CommandStatus()
			case "help":
				gamelogic.PrintClientHelp()
			case "spam":
				if len(playerInput) != 2 {
					fmt.Println("Invalid command: e.g. spam 10")
					continue
				}
				n := playerInput[1]
				num, err := strconv.Atoi(n)
				if err != nil {
					log.Printf("Converting input string to integer: %v", err)
					continue
				}
				for range num {
					maliciousLog := gamelogic.GetMaliciousLog()
					msg := routing.GameLog{
						CurrentTime: time.Now(),
						Message:     maliciousLog,
						Username:    userName,
					}
					err := pubsub.PublishGob(amqpChan, routing.ExchangePerilTopic, routing.GameLogSlug+"."+userName, msg)
					if err != nil {
						log.Printf("Publishing spam game log: %v", err)
					}
				}

			case "quit":
				gamelogic.PrintQuit()
				return
			default:
				fmt.Println("Unknown command")
			}

		}
	}
}
