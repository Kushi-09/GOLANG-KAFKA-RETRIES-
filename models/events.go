package models

type KafkaRequest struct {
	EventID  string `json:"eventid"`
	UserID  string `json:"userid"`
	Action  string `json:"action"`
	Timestamp string `json:"timestamp"`
	Location string `json:"location"`
}
type User struct{
	ID string `json:"userid"`
	Name  string `json:"name"`
	Email string `json:"email"`
	Role  string `json:"role"`
}

type ProcessedEvent struct{
	EventID string `json:"id"`
	Action string `json:"action"`
	Timestamp string `json:"timestamp"`
	Location string `json:"location"`
	User User `json:"user"`
}