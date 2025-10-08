package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
	"kafka-main3/models"
)


func main() {
	
	kafkaReq := models.KafkaRequest{
		EventID: "e900",
		UserID: "u565",
		Action: "doorclose",
		Timestamp:"2025-09-30T10:00:00Z",
		Location: "Bangalore",
	}

	
	kafkaBytes, err := json.Marshal(kafkaReq)
	if err != nil {
		log.Fatal("Failed to marshal JSON:", err)
	}

	
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"localhost:9092"}, 
		Topic:   "raw-events",
	})
	defer writer.Close()

	
	msg := kafka.Message{
		//can add key if there are any partitions
		Value: kafkaBytes,
	}

	
	err = writer.WriteMessages(context.Background(), msg)
	if err != nil {
		log.Println("Kafka push failed:", err)
		return
	}

	fmt.Println("Event pushed to Kafkaprocessing service:", kafkaReq.UserID)
}
