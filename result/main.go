package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"kafka-main3/models"
	"log"

	"kafka-main3/kafkaprocessing/user"

	_ "github.com/lib/pq"
	"github.com/segmentio/kafka-go"
)

func main() {

	db, err := sql.Open("postgres", "postgres://postgres:srrkFY09@localhost:5432/kafka?sslmode=disable")
	if err != nil {
		log.Fatal("DB connection failed", err)
	}

	defer db.Close()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "processed-events",
		GroupID: "result-group",
	})
	defer reader.Close()
	fmt.Println("Result service started...")

	for {

		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Println("kafka read error", err)
			continue
		}

		var processedEvent models.ProcessedEvent
		if err := json.Unmarshal(msg.Value, &processedEvent); err != nil {
			log.Println("JSON unmarshal error", err)
			continue
		}

		exists, err := user.EventExists(db, processedEvent.EventID)
		if err != nil {
			log.Println("Db check has failed")
		}

		if !exists {
			err = user.InsertPassTable(db, processedEvent.User.ID, processedEvent.User.Name, processedEvent.User.Email,
				processedEvent.User.Role, processedEvent.Action, processedEvent.EventID)
			if err != nil {
				log.Println("Passresult insert failed", err)
			} else {
				fmt.Println("Inserted into pass result table")
			}

		} else {
				err = user.InsertDuplicateTable(db, processedEvent.User.ID, processedEvent.User.Name, processedEvent.User.Email,
					processedEvent.User.Role, processedEvent.Action, processedEvent.EventID)
				if err != nil {
					log.Println("Duplicate result insert failed", err)
				} else {
					fmt.Print("Inserted in duplicate result table")
				}

	}

}
}