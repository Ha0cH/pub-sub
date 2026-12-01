package main

import (
	"fmt"
	"log"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
)

func handlerMove(gs *gamelogic.GameState) func(gamelogic.ArmyMove) pubsub.AcknowledgeType {
	return func(mv gamelogic.ArmyMove) pubsub.AcknowledgeType {
		defer fmt.Print("> ")
		outcome := gs.HandleMove(mv)
		switch outcome {
		case gamelogic.MoveOutComeSafe:
			log.Println("Safe Move, no war occured...")
			return pubsub.Ack
		case gamelogic.MoveOutcomeMakeWar:
			log.Println("Move causes war...")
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
