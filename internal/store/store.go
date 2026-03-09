package store

import (
	"database/sql"
	"encoding/json"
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
	db *sql.DB

	mu            sync.Mutex
	mocQueueDepth int
}

var global *Store

func Init(db *sql.DB) {
	global = &Store{db: db}
	seedStock(db)
}

func Global() *Store { return global }

func seedStock(db *sql.DB) {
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
		db.Exec(
			`INSERT INTO stock (product, quantity, reserved, updated_at) VALUES ($1, $2, 0, $3) ON CONFLICT (product) DO NOTHING`,
			p.name, p.qty, time.Now(),
		)
	}
}

func (s *Store) IncrQueueDepth() {
	s.mu.Lock()
	s.mocQueueDepth++
	s.mu.Unlock()
}

func (s *Store) DecrQueueDepth() {
	s.mu.Lock()
	if s.mocQueueDepth > 0 {
		s.mocQueueDepth--
	}
	s.mu.Unlock()
}

func (s *Store) GetQueueDepth() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mocQueueDepth
}

// --- Store Methods ---

func (s *Store) GetAllOrders() []*Order {
	rows, err := s.db.Query(`SELECT id, customer_name, product, quantity, status, created_at, updated_at, rpc_latency_ms, event_published, notes FROM orders ORDER BY created_at DESC`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []*Order
	for rows.Next() {
		o := &Order{}
		rows.Scan(&o.ID, &o.CustomerName, &o.Product, &o.Quantity, &o.Status, &o.CreatedAt, &o.UpdatedAt, &o.RPCLatencyMs, &o.EventPublished, &o.Notes)
		out = append(out, o)
	}
	return out
}

func (s *Store) GetOrder(id string) (*Order, bool) {
	o := &Order{}
	err := s.db.QueryRow(
		`SELECT id, customer_name, product, quantity, status, created_at, updated_at, rpc_latency_ms, event_published, notes FROM orders WHERE id=$1`, id,
	).Scan(&o.ID, &o.CustomerName, &o.Product, &o.Quantity, &o.Status, &o.CreatedAt, &o.UpdatedAt, &o.RPCLatencyMs, &o.EventPublished, &o.Notes)
	if err != nil {
		return nil, false
	}
	return o, true
}

func (s *Store) SaveOrder(o *Order) {
	s.db.Exec(
		`INSERT INTO orders (id, customer_name, product, quantity, status, created_at, updated_at, rpc_latency_ms, event_published, notes)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		ON CONFLICT (id) DO UPDATE SET
			customer_name=EXCLUDED.customer_name, product=EXCLUDED.product, quantity=EXCLUDED.quantity,
			status=EXCLUDED.status, updated_at=EXCLUDED.updated_at, rpc_latency_ms=EXCLUDED.rpc_latency_ms,
			event_published=EXCLUDED.event_published, notes=EXCLUDED.notes`,
		o.ID, o.CustomerName, o.Product, o.Quantity, string(o.Status),
		o.CreatedAt, o.UpdatedAt, o.RPCLatencyMs, o.EventPublished, o.Notes,
	)
}

func (s *Store) GetAllStock() []*StockItem {
	rows, err := s.db.Query(`SELECT product, quantity, reserved, updated_at FROM stock ORDER BY product`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []*StockItem
	for rows.Next() {
		item := &StockItem{}
		rows.Scan(&item.Product, &item.Quantity, &item.Reserved, &item.UpdatedAt)
		out = append(out, item)
	}
	return out
}

func (s *Store) GetStock(product string) (*StockItem, bool) {
	item := &StockItem{}
	err := s.db.QueryRow(`SELECT product, quantity, reserved, updated_at FROM stock WHERE product=$1`, product).
		Scan(&item.Product, &item.Quantity, &item.Reserved, &item.UpdatedAt)
	if err != nil {
		return nil, false
	}
	return item, true
}

func (s *Store) UpdateStock(product string, delta int) bool {
	result, err := s.db.Exec(
		`UPDATE stock SET quantity=quantity+$1, updated_at=$2 WHERE product=$3 AND quantity+$1 >= 0`,
		delta, time.Now(), product,
	)
	if err != nil {
		return false
	}
	n, _ := result.RowsAffected()
	return n > 0
}

func (s *Store) SetStock(product string, quantity int) {
	s.db.Exec(
		`INSERT INTO stock (product, quantity, reserved, updated_at) VALUES ($1, $2, 0, $3)
		ON CONFLICT (product) DO UPDATE SET quantity=EXCLUDED.quantity, updated_at=EXCLUDED.updated_at`,
		product, quantity, time.Now(),
	)
}

func (s *Store) ReserveStock(product string, quantity int) {
	s.db.Exec(
		`UPDATE stock SET reserved=LEAST(reserved+$1, quantity) WHERE product=$2`,
		quantity, product,
	)
}

func (s *Store) GetStockCount() int {
	var n int
	s.db.QueryRow(`SELECT COUNT(*) FROM stock`).Scan(&n)
	return n
}

func (s *Store) GetAllShipments() []*Shipment {
	rows, err := s.db.Query(`SELECT id, order_id, customer_name, product, quantity, status, dispatched_at, delivered_at, tracking_events, eventual_consistency_delay FROM shipments ORDER BY dispatched_at DESC`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []*Shipment
	for rows.Next() {
		sh := &Shipment{}
		var trackingJSON []byte
		var deliveredAt sql.NullTime
		rows.Scan(&sh.ID, &sh.OrderID, &sh.CustomerName, &sh.Product, &sh.Quantity, &sh.Status, &sh.DispatchedAt, &deliveredAt, &trackingJSON, &sh.EventualConsistencyDelay)
		if deliveredAt.Valid {
			sh.DeliveredAt = &deliveredAt.Time
		}
		json.Unmarshal(trackingJSON, &sh.TrackingEvents)
		out = append(out, sh)
	}
	return out
}

func (s *Store) GetShipment(id string) (*Shipment, bool) {
	sh := &Shipment{}
	var trackingJSON []byte
	var deliveredAt sql.NullTime
	err := s.db.QueryRow(
		`SELECT id, order_id, customer_name, product, quantity, status, dispatched_at, delivered_at, tracking_events, eventual_consistency_delay FROM shipments WHERE id=$1`, id,
	).Scan(&sh.ID, &sh.OrderID, &sh.CustomerName, &sh.Product, &sh.Quantity, &sh.Status, &sh.DispatchedAt, &deliveredAt, &trackingJSON, &sh.EventualConsistencyDelay)
	if err != nil {
		return nil, false
	}
	if deliveredAt.Valid {
		sh.DeliveredAt = &deliveredAt.Time
	}
	json.Unmarshal(trackingJSON, &sh.TrackingEvents)
	return sh, true
}

func (s *Store) SaveShipment(sh *Shipment) {
	trackingJSON, _ := json.Marshal(sh.TrackingEvents)
	s.db.Exec(
		`INSERT INTO shipments (id, order_id, customer_name, product, quantity, status, dispatched_at, delivered_at, tracking_events, eventual_consistency_delay)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		ON CONFLICT (id) DO UPDATE SET
			order_id=EXCLUDED.order_id, customer_name=EXCLUDED.customer_name, product=EXCLUDED.product,
			quantity=EXCLUDED.quantity, status=EXCLUDED.status, dispatched_at=EXCLUDED.dispatched_at,
			delivered_at=EXCLUDED.delivered_at, tracking_events=EXCLUDED.tracking_events,
			eventual_consistency_delay=EXCLUDED.eventual_consistency_delay`,
		sh.ID, sh.OrderID, sh.CustomerName, sh.Product, sh.Quantity, string(sh.Status),
		sh.DispatchedAt, sh.DeliveredAt, trackingJSON, sh.EventualConsistencyDelay,
	)
}

func (s *Store) IsWarehouseOnline() bool {
	var online bool
	var crashUntil time.Time
	err := s.db.QueryRow(`SELECT online, crash_until FROM warehouse_state WHERE id=1`).Scan(&online, &crashUntil)
	if err != nil {
		return true
	}
	if time.Now().Before(crashUntil) {
		return false
	}
	return online
}

func (s *Store) SimulateWarehouseCrash(duration time.Duration) {
	s.db.Exec(`UPDATE warehouse_state SET online=false, crash_until=$1 WHERE id=1`, time.Now().Add(duration))
}

func (s *Store) RecoverWarehouse() {
	s.db.Exec(`UPDATE warehouse_state SET online=true, crash_until=NOW() WHERE id=1`)
}

func (s *Store) GetWarehouseCrashUntil() time.Time {
	var crashUntil time.Time
	s.db.QueryRow(`SELECT crash_until FROM warehouse_state WHERE id=1`).Scan(&crashUntil)
	return crashUntil
}

func (s *Store) RecordRPCCall(latencyMs int64, success bool) {
	errInc := int64(0)
	if !success {
		errInc = 1
	}
	s.db.Exec(
		`UPDATE metrics SET rpc_call_count=rpc_call_count+1, rpc_total_latency=rpc_total_latency+$1, rpc_error_count=rpc_error_count+$2 WHERE id=1`,
		latencyMs, errInc,
	)
}

func (s *Store) RecordMOCEvent(latencyMs int64, retry bool, dlq bool) {
	retryInc := int64(0)
	if retry {
		retryInc = 1
	}
	dlqInc := int64(0)
	if dlq {
		dlqInc = 1
	}
	s.db.Exec(
		`UPDATE metrics SET moc_event_count=moc_event_count+1, moc_total_latency=moc_total_latency+$1, moc_retry_count=moc_retry_count+$2, moc_dlq_count=moc_dlq_count+$3 WHERE id=1`,
		latencyMs, retryInc, dlqInc,
	)
}

func (s *Store) AppendEventLog(entry EventLogEntry) {
	s.db.Exec(
		`INSERT INTO event_log (id, timestamp, type, event, latency_ms, success, node_from, node_to) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		entry.ID, entry.Timestamp, entry.Type, entry.Event, entry.LatencyMs, entry.Success, entry.NodeFrom, entry.NodeTo,
	)
}

func (s *Store) AppendLoadTestResult(result LoadTestResult) {
	s.db.Exec(
		`INSERT INTO load_test_results (load_level, protocol, avg_latency_ms, max_latency_ms, min_latency_ms, success_rate, throughput_rps, timestamp) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		result.LoadLevel, result.Protocol, result.AvgLatencyMs, result.MaxLatencyMs, result.MinLatencyMs, result.SuccessRate, result.ThroughputRPS, result.Timestamp,
	)
}

func (s *Store) GetMetrics() MetricsSnapshot {
	var rpcCount, rpcTotal, rpcErr int64
	s.db.QueryRow(`SELECT COUNT(*), COALESCE(SUM(latency_ms),0), COUNT(*) FILTER (WHERE success=false) FROM event_log WHERE type='RPC'`).
		Scan(&rpcCount, &rpcTotal, &rpcErr)

	var mocCount, mocTotal int64
	s.db.QueryRow(`SELECT COUNT(*), COALESCE(SUM(latency_ms),0) FROM event_log WHERE type='MOC'`).
		Scan(&mocCount, &mocTotal)

	var mocRetry, mocDLQ int64
	s.db.QueryRow(`SELECT moc_retry_count, moc_dlq_count FROM metrics WHERE id=1`).
		Scan(&mocRetry, &mocDLQ)

	s.mu.Lock()
	mocQD := s.mocQueueDepth
	s.mu.Unlock()

	var rpcAvg, mocAvg float64
	if rpcCount > 0 {
		rpcAvg = float64(rpcTotal) / float64(rpcCount)
	}
	if mocCount > 0 {
		mocAvg = float64(mocTotal) / float64(mocCount)
	}

	var totalOrders, totalShipments, totalStock int
	s.db.QueryRow(`SELECT COUNT(*) FROM orders`).Scan(&totalOrders)
	s.db.QueryRow(`SELECT COUNT(*) FROM shipments`).Scan(&totalShipments)
	s.db.QueryRow(`SELECT COUNT(*) FROM stock`).Scan(&totalStock)

	var eventLog []EventLogEntry
	rows, err := s.db.Query(`SELECT id, timestamp, type, event, latency_ms, success, node_from, node_to FROM event_log ORDER BY timestamp DESC LIMIT 50`)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			e := EventLogEntry{}
			rows.Scan(&e.ID, &e.Timestamp, &e.Type, &e.Event, &e.LatencyMs, &e.Success, &e.NodeFrom, &e.NodeTo)
			eventLog = append(eventLog, e)
		}
	}

	var loadResults []LoadTestResult
	lrows, err := s.db.Query(`SELECT load_level, protocol, avg_latency_ms, max_latency_ms, min_latency_ms, success_rate, throughput_rps, timestamp FROM load_test_results ORDER BY timestamp DESC LIMIT 20`)
	if err == nil {
		defer lrows.Close()
		for lrows.Next() {
			r := LoadTestResult{}
			lrows.Scan(&r.LoadLevel, &r.Protocol, &r.AvgLatencyMs, &r.MaxLatencyMs, &r.MinLatencyMs, &r.SuccessRate, &r.ThroughputRPS, &r.Timestamp)
			loadResults = append(loadResults, r)
		}
	}

	return MetricsSnapshot{
		TotalOrders:     totalOrders,
		TotalShipments:  totalShipments,
		TotalStockItems: totalStock,
		WarehouseOnline: s.IsWarehouseOnline(),
		RPCCallCount:    rpcCount,
		RPCAvgLatencyMs: rpcAvg,
		RPCErrorCount:   rpcErr,
		MOCEventCount:   mocCount,
		MOCAvgLatencyMs: mocAvg,
		MOCQueueDepth:   mocQD,
		MOCRetryCount:   mocRetry,
		MOCDLQCount:     mocDLQ,
		EventLog:        eventLog,
		LoadTestResults: loadResults,
		Timestamp:       time.Now(),
	}
}
