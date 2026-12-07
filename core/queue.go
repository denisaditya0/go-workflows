package core

import (
	"database/sql"
	"errors"
	"fmt"
	"regexp"
)

type Queue string

var _ sql.Scanner = (*Queue)(nil)

func (q Queue) Value() (string, error) {
	return string(q), nil
}

func (q *Queue) Scan(value interface{}) error {
	switch v := value.(type) {
	case string:
		*q = Queue(v)
		return nil
	case []byte:
		*q = Queue(v)
		return nil
	case nil:
		return errors.New("cannot scan NULL into queue")
	default:
		return fmt.Errorf("cannot scan %T into queue", value)
	}
}

const (
	QueueDefault = Queue("default")
	QueueSystem  = Queue("_system_")
)

var validQueueName = regexp.MustCompile(`^[a-zA-Z0-9_-]{4,31}$`)

// ValidQueue ensures that the queue name is valid.
func ValidQueue(q Queue) error {
	if !validQueueName.MatchString(string(q)) {
		return errors.New("invalid queue name")
	}

	return nil
}
