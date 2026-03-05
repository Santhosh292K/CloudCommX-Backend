package store

import (
	"sync"
	"time"
)

// --- Domain Models ---

type OrderStatus string
type ShipmentStatus string

const (
	OrderPending   OrderStatus = "pending"
	OrderApproved  OrderStatus = "approved"
	OrderRejected  OrderStatus = "rejected"
	OrderShipped   OrderStatus = "shipped"
	OrderDelivered OrderStatus = "delivered"

	ShipmentDispatched ShipmentStatus = "dispatched"
	ShipmentInTransit  ShipmentStatus = "in_transit"
	ShipmentDelivered  ShipmentStatus = "delivered"
	ShipmentDelayed    ShipmentStatus = "delayed"
)

type Order struct {
	ID             string      `json:"id"`
	CustomerName   string      `json:"customer_name"`
	Product        string      `json:"product"`
	Quantity       int         `json:"quantity"`
	Status         OrderStatus `json:"status"`
	CreatedAt      time.Time   `json:"created_at"`
	UpdatedAt      time.Time   `json:"updated_at"`
	RPCLatencyMs   int64       `json:"rpc_latency_ms"`
	EventPublished bool        `json:"event_published"`
	Notes          string      `json:"notes"`
}

type StockItem struct {
	Product   string    `json:"product"`
	Quantity  int       `json:"quantity"`
	Reserved  int       `json:"reserved"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Shipment struct {
	ID                       string          `json:"id"`
	OrderID                  string          `json:"order_id"`
	CustomerName             string          `json:"customer_name"`
	Product                  string          `json:"product"`
	Quantity                 int             `json:"quantity"`
	Status                   ShipmentStatus  `json:"status"`
	DispatchedAt             time.Time       `json:"dispatched_at"`
	DeliveredAt              *time.Time      `json:"delivered_at,omitempty"`
	TrackingEvents           []TrackingEvent `json:"tracking_events"`
	EventualConsistencyDelay int             `json:"eventual_consistency_delay_ms"`
}

type TrackingEvent struct {
	Timestamp time.Time `json:"timestamp"`
	Event     string    `json:"event"`
	Location  string    `json:"location"`
}

type MetricsSnapshot struct {
	TotalOrders     int              `json:"total_orders"`
	TotalShipments  int              `json:"total_shipments"`
	TotalStockItems int              `json:"total_stock_items"`
	WarehouseOnline bool             `json:"warehouse_online"`
	RPCCallCount    int64            `json:"rpc_call_count"`
	RPCAvgLatencyMs float64          `json:"rpc_avg_latency_ms"`
	RPCErrorCount   int64            `json:"rpc_error_count"`
	MOCEventCount   int64            `json:"moc_event_count"`
	MOCAvgLatencyMs float64          `json:"moc_avg_latency_ms"`
	MOCQueueDepth   int              `json:"moc_queue_depth"`
	MOCRetryCount   int64            `json:"moc_retry_count"`
	MOCDLQCount     int64            `json:"moc_dlq_count"`
	EventLog        []EventLogEntry  `json:"event_log"`
	LoadTestResults []LoadTestResult `json:"load_test_results"`
	Timestamp       time.Time        `json:"timestamp"`
}

type EventLogEntry struct {
	ID        string    `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	Type      string    `json:"type"`
	Event     string    `json:"event"`
	LatencyMs int64     `json:"latency_ms"`
	Success   bool      `json:"success"`
	NodeFrom  string    `json:"node_from"`
	NodeTo    string    `json:"node_to"`
}

type LoadTestResult struct {
	LoadLevel     int       `json:"load_level"`
	Protocol      string    `json:"protocol"`
	AvgLatencyMs  float64   `json:"avg_latency_ms"`
	MaxLatencyMs  float64   `json:"max_latency_ms"`
	MinLatencyMs  float64   `json:"min_latency_ms"`
	SuccessRate   float64   `json:"success_rate"`
	ThroughputRPS float64   `json:"throughput_rps"`
	Timestamp     time.Time `json:"timestamp"`
}

// --- Global Store ---

type Store struct {
	Mu sync.RWMutex // exported so warehouse handler can use it

	Orders    map[string]*Order
	Stock     map[string]*StockItem
	Shipments map[string]*Shipment

	RPCCallCount    int64
	RPCTotalLatency int64
	RPCErrorCount   int64

	MOCEventCount   int64
	MOCTotalLatency int64
	MOCRetryCount   int64
	MOCDLQCount     int64
	MOCQueueDepth   int

	EventLog        []EventLogEntry
	LoadTestResults []LoadTestResult

	WarehouseOnline     bool
	WarehouseCrashUntil time.Time
}

var global = &Store{
	Orders:          make(map[string]*Order),
	Stock:           make(map[string]*StockItem),
	Shipments:       make(map[string]*Shipment),
	EventLog:        make([]EventLogEntry, 0, 200),
	LoadTestResults: make([]LoadTestResult, 0, 20),
	WarehouseOnline: true,
}

func Global() *Store { return global }

func init() {
	products := []struct {
		name string
		qty  int
	}{
		{"Laptop Pro X1", 150},
		{"Smart Phone Z9", 300},
		{"Wireless Headset", 500},
		{"USB-C Hub", 800},
		{"Mechanical Keyboard", 200},
		{"4K Monitor", 75},
		{"Ergonomic Chair", 50},
		{"Standing Desk", 30},
	}
	for _, p := range products {
		global.Stock[p.name] = &StockItem{
			Product:   p.name,
			Quantity:  p.qty,
			UpdatedAt: time.Now(),
		}
	}
}

// --- Queue Depth Helpers (used by eventbus across package boundary) ---

func (s *Store) IncrQueueDepth() {
	s.Mu.Lock()
	s.MOCQueueDepth++
	s.Mu.Unlock()
}

func (s *Store) DecrQueueDepth() {
	s.Mu.Lock()
	if s.MOCQueueDepth > 0 {
		s.MOCQueueDepth--
	}
	s.Mu.Unlock()
}

func (s *Store) GetQueueDepth() int {
	s.Mu.RLock()
	defer s.Mu.RUnlock()
	return s.MOCQueueDepth
}

// --- Store Methods ---

func (s *Store) GetAllOrders() []*Order {
	s.Mu.RLock()
	defer s.Mu.RUnlock()
	out := make([]*Order, 0, len(s.Orders))
	for _, o := range s.Orders {
		out = append(out, o)
	}
	return out
}

func (s *Store) GetOrder(id string) (*Order, bool) {
	s.Mu.RLock()
	defer s.Mu.RUnlock()
	o, ok := s.Orders[id]
	return o, ok
}

func (s *Store) SaveOrder(o *Order) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.Orders[o.ID] = o
}

func (s *Store) GetAllStock() []*StockItem {
	s.Mu.RLock()
	defer s.Mu.RUnlock()
	out := make([]*StockItem, 0, len(s.Stock))
	for _, item := range s.Stock {
		out = append(out, item)
	}
	return out
}

func (s *Store) GetStock(product string) (*StockItem, bool) {
	s.Mu.RLock()
	defer s.Mu.RUnlock()
	item, ok := s.Stock[product]
	return item, ok
}

func (s *Store) UpdateStock(product string, delta int) bool {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	item, ok := s.Stock[product]
	if !ok {
		return false
	}
	if item.Quantity+delta < 0 {
		return false
	}
	item.Quantity += delta
	item.UpdatedAt = time.Now()
	return true
}

func (s *Store) GetAllShipments() []*Shipment {
	s.Mu.RLock()
	defer s.Mu.RUnlock()
	out := make([]*Shipment, 0, len(s.Shipments))
	for _, sh := range s.Shipments {
		out = append(out, sh)
	}
	return out
}

func (s *Store) GetShipment(id string) (*Shipment, bool) {
	s.Mu.RLock()
	defer s.Mu.RUnlock()
	sh, ok := s.Shipments[id]
	return sh, ok
}

func (s *Store) SaveShipment(sh *Shipment) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.Shipments[sh.ID] = sh
}

func (s *Store) IsWarehouseOnline() bool {
	s.Mu.RLock()
	defer s.Mu.RUnlock()
	if time.Now().Before(s.WarehouseCrashUntil) {
		return false
	}
	return s.WarehouseOnline
}

func (s *Store) SimulateWarehouseCrash(duration time.Duration) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.WarehouseCrashUntil = time.Now().Add(duration)
	s.WarehouseOnline = false
}

func (s *Store) RecoverWarehouse() {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.WarehouseOnline = true
	s.WarehouseCrashUntil = time.Time{}
}

func (s *Store) RecordRPCCall(latencyMs int64, success bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.RPCCallCount++
	s.RPCTotalLatency += latencyMs
	if !success {
		s.RPCErrorCount++
	}
}

func (s *Store) RecordMOCEvent(latencyMs int64, retry bool, dlq bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.MOCEventCount++
	s.MOCTotalLatency += latencyMs
	if retry {
		s.MOCRetryCount++
	}
	if dlq {
		s.MOCDLQCount++
	}
}

func (s *Store) AppendEventLog(e EventLogEntry) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.EventLog = append(s.EventLog, e)
	if len(s.EventLog) > 200 {
		s.EventLog = s.EventLog[len(s.EventLog)-200:]
	}
}

func (s *Store) AppendLoadTestResult(r LoadTestResult) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.LoadTestResults = append(s.LoadTestResults, r)
	if len(s.LoadTestResults) > 50 {
		s.LoadTestResults = s.LoadTestResults[len(s.LoadTestResults)-50:]
	}
}

func (s *Store) GetMetrics() MetricsSnapshot {
	s.Mu.RLock()
	defer s.Mu.RUnlock()

	rpcAvg := 0.0
	if s.RPCCallCount > 0 {
		rpcAvg = float64(s.RPCTotalLatency) / float64(s.RPCCallCount)
	}
	mocAvg := 0.0
	if s.MOCEventCount > 0 {
		mocAvg = float64(s.MOCTotalLatency) / float64(s.MOCEventCount)
	}

	logs := make([]EventLogEntry, len(s.EventLog))
	copy(logs, s.EventLog)
	results := make([]LoadTestResult, len(s.LoadTestResults))
	copy(results, s.LoadTestResults)

	isOnline := s.WarehouseOnline && time.Now().After(s.WarehouseCrashUntil)

	return MetricsSnapshot{
		TotalOrders:     len(s.Orders),
		TotalShipments:  len(s.Shipments),
		TotalStockItems: len(s.Stock),
		WarehouseOnline: isOnline,
		RPCCallCount:    s.RPCCallCount,
		RPCAvgLatencyMs: rpcAvg,
		RPCErrorCount:   s.RPCErrorCount,
		MOCEventCount:   s.MOCEventCount,
		MOCAvgLatencyMs: mocAvg,
		MOCQueueDepth:   s.MOCQueueDepth,
		MOCRetryCount:   s.MOCRetryCount,
		MOCDLQCount:     s.MOCDLQCount,
		EventLog:        logs,
		LoadTestResults: results,
		Timestamp:       time.Now(),
	}
}
