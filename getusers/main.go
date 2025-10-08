package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"kafka-main3/models"
	"log"
	"net/http"

	_ "github.com/lib/pq"
)

func main() {

	db, err := sql.Open("postgres", "postgres://postgres:srrkFY09@localhost:5432/kafka?sslmode=disable")
	if err != nil {
		log.Fatal("DB connection failed:", err)
	}
	defer db.Close()

	http.HandleFunc("/getuser", func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		if id == "" {
			http.Error(w, "missing id param", http.StatusBadRequest)
			return
		}

		var u models.User
		query := `SELECT user_id, name, email, role FROM userstable WHERE user_id=$1`
		err := db.QueryRow(query, id).Scan(&u.ID, &u.Name, &u.Email, &u.Role)
		if err == sql.ErrNoRows {
			http.Error(w, "user not found", http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, "db error", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(u)
	})

	addr := ":8081"
	fmt.Println("GetUsers service running at http://localhost" + addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}
