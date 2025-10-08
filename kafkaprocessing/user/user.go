package user

import (
	"database/sql"
)



func InsertPassTable(db *sql.DB, userid string, name string, email string, role string, action string, eventid string) error {
	query := `INSERT INTO pass_result (user_id, name, email, role, action, eventid) VALUES ($1, $2, $3, $4, $5, $6)`
	_, err := db.Exec(query, userid, name, email, role, action, eventid)
	return err
}

func InsertDuplicateTable(db *sql.DB, userid string, name string, email string, role string, action string, eventid string) error {
	query := `INSERT INTO duplicate_result (user_id, name, email, role, action, eventid) VALUES ($1, $2, $3, $4, $5, $6)`
	_, err := db.Exec(query, userid, name, email, role, action, eventid)
	return err

}

func EventExists(db *sql.DB, eventid string) (bool, error) {
	var exists bool
	query := `SELECT EXISTS (SELECT 1 FROM pass_result where eventid=$1)`
	err := db.QueryRow(query, eventid).Scan(&exists)

	if err != nil {
		return false, err
	}
	return exists, nil

}


