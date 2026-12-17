package queue

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// MediaQueue carries image-processing jobs; MediaDLQ stores failed jobs.
	MediaQueue = "media.process"
	MediaDLQ   = "media.process.dlq"
)

// Dial opens a RabbitMQ connection. Callers own the connection lifecycle.
func Dial(rawURL string) (*amqp.Connection, error) {
	conn, err := amqp.Dial(rawURL)
	if err != nil {
		return nil, fmt.Errorf("dial rabbitmq: %w", err)
	}
	return conn, nil
}
