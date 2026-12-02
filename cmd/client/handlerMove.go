package main

import (
	"fmt"
	"log"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func handlerMove(gs *gamelogic.GameState, amqpChan *amqp.Channel) func(gamelogic.ArmyMove) pubsub.AcknowledgeType {
	return func(mv gamelogic.ArmyMove) pubsub.AcknowledgeType {
		defer fmt.Print("> ")
		outcome := gs.HandleMove(mv)
		switch outcome {
		case gamelogic.MoveOutComeSafe:
			log.Println("Safe Move, no war occured...")
			return pubsub.Ack
		case gamelogic.MoveOutcomeMakeWar:
			log.Println("Move causes war...")

			defender := gs.GetPlayerSnap()
			err := pubsub.PublishJSON(
				amqpChan,
				routing.ExchangePerilTopic,
				routing.WarRecognitionsPrefix+"."+defender.Username,
				gamelogic.RecognitionOfWar{
					Attacker: mv.Player,
					Defender: defender,
				},
			)
			if err != nil {
				log.Printf("Publishing a war message: %v", err)
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		case gamelogic.MoveOutcomeSamePlayer:
			log.Println("Ignoring own move...")
			return pubsub.NackDiscard
		default:
			log.Println("Unknown move outcome")
			return pubsub.NackDiscard
		}
	}
}
