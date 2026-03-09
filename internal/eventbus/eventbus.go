package eventbus

import (
	"log"
	"sync"
	"time"

	"cloudcommx/backend/internal/store"

	"github.com/google/uuid"
)

// Event types
const (
	EventOrderCreated       = "OrderCreated"
	EventStockUpdated       = "StockUpdated"
	EventShipmentDispatched = "ShipmentDispatched"
	EventDeliveryCompleted  = "DeliveryCompleted"
	EventShipmentStatus     = "ShipmentStatus"
)

type Message struct {
	ID        string
	Type      string
	Payload   interface{}
	Timestamp time.Time
	Retries   int
}

type Handler func(msg Message) error

// EventBus simulates a Message-Oriented Middleware (MOC)
type EventBus struct {
	mu          sync.RWMutex
	subscribers map[string][]Handler
	queue       chan Message
	dlq         []Message // Dead-Letter Queue
	dlqMu       sync.Mutex
}

var bus = &EventBus{
	subscribers: make(map[string][]Handler),
	queue:       make(chan Message, 500),
	dlq:         make([]Message, 0),
}

func Global() *EventBus { return bus }

// Subscribe registers a handler for an event type (MOC consumer)
func (b *EventBus) Subscribe(eventType string, handler Handler) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subscribers[eventType] = append(b.subscribers[eventType], handler)
	log.Printf("[MOC] Subscribed handler for event: %s", eventType)
}

// Publish sends an event to the bus (MOC producer) - NON-BLOCKING
// Returns true if the message was queued, false if the queue was full and the message was dropped.
func (b *EventBus) Publish(eventType string, payload interface{}) bool {
	msg := Message{
		ID:        uuid.New().String(),
		Type:      eventType,
		Payload:   payload,
		Timestamp: time.Now(),
	}

	s := store.Global()
	s.IncrQueueDepth()

	select {
	case b.queue <- msg:
		log.Printf("[MOC] Published event: %s (id=%s)", eventType, msg.ID)
		return true
	default:
		log.Printf("[MOC] Queue full! Dropping event: %s", eventType)
		s.DecrQueueDepth()
		return false
	}
}

// Start launches the event dispatcher goroutine
func (b *EventBus) Start() {
	go b.dispatch()
	log.Println("[MOC] Event bus started")
}

func (b *EventBus) dispatch() {
	for msg := range b.queue {
		start := time.Now()
		s := store.Global()

		b.mu.RLock()
		handlers := b.subscribers[msg.Type]
		b.mu.RUnlock()

		var lastErr error
		success := false

		for attempt := 0; attempt <= 3; attempt++ {
			if attempt > 0 {
				time.Sleep(time.Duration(attempt*200) * time.Millisecond)
				msg.Retries++
				log.Printf("[MOC] Retry %d for event %s (id=%s)", attempt, msg.Type, msg.ID)
			}

			allOK := true
			for _, h := range handlers {
				if err := h(msg); err != nil {
					lastErr = err
					allOK = false
					log.Printf("[MOC] Handler error for %s: %v", msg.Type, err)
					break
				}
			}
			if allOK {
				success = true
				break
			}
		}

		latencyMs := time.Since(start).Milliseconds()

		// Update queue depth
		s.DecrQueueDepth()

		retry := msg.Retries > 0
		dlq := false

		if !success {
			dlq = true
			b.dlqMu.Lock()
			b.dlq = append(b.dlq, msg)
			b.dlqMu.Unlock()
			log.Printf("[MOC] Event moved to DLQ: %s (id=%s, err=%v)", msg.Type, msg.ID, lastErr)
		}

		s.RecordMOCEvent(latencyMs, retry, dlq)
		s.AppendEventLog(store.EventLogEntry{
			ID:        uuid.New().String(),
			Timestamp: time.Now(),
			Type:      "MOC",
			Event:     msg.Type,
			LatencyMs: latencyMs,
			Success:   success,
			NodeFrom:  resolveProducer(msg.Type),
			NodeTo:    resolveConsumer(msg.Type),
		})
	}
}

func (b *EventBus) GetDLQ() []Message {
	b.dlqMu.Lock()
	defer b.dlqMu.Unlock()
	out := make([]Message, len(b.dlq))
	copy(out, b.dlq)
	return out
}

func (b *EventBus) QueueDepth() int {
	return store.Global().GetQueueDepth()
}

func resolveProducer(eventType string) string {
	switch eventType {
	case EventOrderCreated:
		return "Order Management"
	case EventStockUpdated:
		return "Warehouse"
	case EventShipmentDispatched, EventShipmentStatus:
		return "Shipment & Tracking"
	case EventDeliveryCompleted:
		return "Shipment & Tracking"
	}
	return "Unknown"
}

func resolveConsumer(eventType string) string {
	switch eventType {
	case EventOrderCreated:
		return "Warehouse"
	case EventStockUpdated:
		return "Analytics"
	case EventShipmentDispatched:
		return "Analytics"
	case EventDeliveryCompleted:
		return "Analytics"
	case EventShipmentStatus:
		return "Order Management"
	}
	return "Unknown"
}
