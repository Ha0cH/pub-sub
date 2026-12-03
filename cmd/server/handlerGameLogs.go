package main

import (
	"fmt"
	"log"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
)

func handlerGameLogs(gl routing.GameLog) pubsub.AcknowledgeType {
	defer fmt.Print("\n>")
	err := gamelogic.WriteLog(gl)
	if err != nil {
		log.Printf("Writing log: %v", err)
		return pubsub.NackRequeue
	}
	return pubsub.Ack

}
