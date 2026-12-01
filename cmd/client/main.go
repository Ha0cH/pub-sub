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
	fmt.Println("Starting Peril client...")
	connectionString := "amqp://guest:guest@localhost:5672/"
	connection, err := amqp.Dial(connectionString)
	if err != nil {
		log.Fatalf("Connecting to RabbitMQ server: %v", err)
	}
	defer connection.Close()
	fmt.Println("Connected to RabbitMQ server!")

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
				_, err := gameState.CommandMove(playerInput)
				if err != nil {
					fmt.Printf("Move error: %v", err)
				}
			case "status":
				gameState.CommandStatus()
			case "help":
				gamelogic.PrintClientHelp()
			case "spam":
				fmt.Println("Spamming not allowed yet!")
			case "quit":
				gamelogic.PrintQuit()
				return
			default:
				fmt.Println("Unknown command")
			}

		}
	}
}
