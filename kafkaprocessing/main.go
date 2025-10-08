package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"time"

	//"io/ioutil"
	"log"
	"net/http"

	//"kafka-main3/kafkaprocessing/user"
	"kafka-main3/models"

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
		Topic:   "raw-events",
		GroupID: "kafkaprocessing-group",

	})
	defer reader.Close()

	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic : "processed-events",
	})
	defer writer.Close()

	fmt.Println("Kafka processing service has started...")

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Println("Kafka read err", err)
			continue
		}

		var kafkaReq models.KafkaRequest
		if err := json.Unmarshal(msg.Value, &kafkaReq); err != nil {
			log.Println("JSON unmarshal error", err)
			continue
		}

		
		userURL := fmt.Sprintf("http://localhost:8081/getuser?id=%s", kafkaReq.UserID)

    var (
     resp *http.Response
     retries int = 3 
    )

 for retries > 0 {
    var err error
    resp, err = http.Get(userURL)
    if err != nil {
        log.Println("Error calling GetUsers service:", err)
        retries--
		if retries > 0 {
            log.Println("Retrying in 1 minute...")
            time.Sleep(1 * time.Minute)  //waiting
        }
    } else if resp.StatusCode != http.StatusOK {
        log.Println("GetUsers service returned status:", resp.Status)
        retries--
		if retries > 0 {
            log.Println("Retrying in 1 minute...")
            time.Sleep(1 * time.Minute)  //waiting
        }
    } else {
        // Success
        break
    }

    if retries == 0 {
        log.Println("All retries failed.!")
    }
}


if resp == nil || resp.StatusCode != http.StatusOK {
    continue
}
defer resp.Body.Close()

body, _ := io.ReadAll(resp.Body)



		var u models.User
		err = json.Unmarshal(body, &u)
		log.Printf("Fetched user from GetUsers: ID=%s, Name=%s, Email=%s, Role=%s", u.ID, u.Name, u.Email, u.Role)
		if err != nil {

			log.Println("JSON unmarshal error from GetUsers response:", err)
			continue
		}
		

		processed := models.ProcessedEvent{
			EventID:   kafkaReq.EventID,
	        Action:    kafkaReq.Action,
	        Timestamp: kafkaReq.Timestamp,
	        Location:  kafkaReq.Location,
	        User: models.User{
		     ID: u.ID,
		     Name: u.Name,
		     Email: u.Email,
		     Role: u.Role,
	        },
		}

		//write message to final service

		processedBytes, err := json.Marshal(processed)
		if err != nil{
			log.Println("Json marshal failed!", err)
			continue
		}

		err = writer.WriteMessages(context.Background(), kafka.Message{
			Value: processedBytes,
		})
		if err != nil{
			log.Println("Kafka write err", err)
		}else{
			log.Println("kafka event pushed to result service", processed.EventID)
		}
		
	}

}
