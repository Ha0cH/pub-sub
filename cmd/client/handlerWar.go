package main

import (
	"fmt"
	"log"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	amqp "github.com/rabbitmq/amqp091-go"
)

func handlerWar(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.RecognitionOfWar) pubsub.AcknowledgeType {
	return func(war gamelogic.RecognitionOfWar) pubsub.AcknowledgeType {
		defer fmt.Print("> ")

		var logMsg string
		warOutCome, winner, loser := gs.HandleWar(war)
		switch warOutCome {
		case gamelogic.WarOutcomeNotInvolved:
			return pubsub.NackRequeue
		case gamelogic.WarOutcomeNoUnits:
			return pubsub.NackDiscard
		case gamelogic.WarOutcomeOpponentWon:
			logMsg = fmt.Sprintf("%s won a war against %s", winner, loser)

		case gamelogic.WarOutcomeYouWon:
			logMsg = fmt.Sprintf("%s won a war against %s", winner, loser)

		case gamelogic.WarOutcomeDraw:
			logMsg = fmt.Sprintf("A war between %s and %s resulted in a draw", winner, loser)

		default:
			log.Println("Unknown War Outcome type")
			return pubsub.NackDiscard
		}
		err := pubsub.HelperPublishGameLog(ch, war.Attacker.Username, logMsg)
		if err != nil {
			log.Println(err)
			return pubsub.NackRequeue
		}
		return pubsub.Ack
	}
}
