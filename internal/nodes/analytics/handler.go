package analytics

import (
	"encoding/json"
	"math"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"cloudcommx/backend/internal/eventbus"
	"cloudcommx/backend/internal/rpc"
	"cloudcommx/backend/internal/store"

	"github.com/google/uuid"
)

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

// GetMetrics handles GET /api/analytics/metrics
// Uses DIRECT RPC call (synchronous) to fetch system-wide metrics
func GetMetrics(w http.ResponseWriter, r *http.Request) {
	snap, err := rpc.GetMetricsRPC()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

// GetComparison handles GET /api/analytics/comparison
// Returns structured RPC vs MOC comparison data for charting
func GetComparison(w http.ResponseWriter, r *http.Request) {
	s := store.Global()
	m := s.GetMetrics()

	rpcAvg := m.RPCAvgLatencyMs
	if rpcAvg == 0 {
		rpcAvg = 45 // default seed
	}
	mocAvg := m.MOCAvgLatencyMs
	if mocAvg == 0 {
		mocAvg = 8 // default seed
	}

	comparison := map[string]interface{}{
		"rpc": map[string]interface{}{
			"name":            "RPC (gRPC-style)",
			"avg_latency_ms":  math.Round(rpcAvg*100) / 100,
			"call_count":      m.RPCCallCount,
			"error_count":     m.RPCErrorCount,
			"pattern":         "synchronous",
			"blocking":        true,
			"consistency":     "strong",
			"failure_mode":    "immediate error propagation",
			"use_case":        "stock validation, shipment approval",
			"throughput_note": "limited by slowest node",
		},
		"moc": map[string]interface{}{
			"name":            "MOC (Event Bus)",
			"avg_latency_ms":  math.Round(mocAvg*100) / 100,
			"event_count":     m.MOCEventCount,
			"queue_depth":     m.MOCQueueDepth,
			"retry_count":     m.MOCRetryCount,
			"dlq_count":       m.MOCDLQCount,
			"pattern":         "asynchronous",
			"blocking":        false,
			"consistency":     "eventual",
			"failure_mode":    "retry + dead-letter queue",
			"use_case":        "order events, stock updates, delivery notifications",
			"throughput_note": "decoupled, scales independently",
		},
		"cap_theorem": map[string]interface{}{
			"rpc_trade_off": "Consistency + Partition Tolerance (CP)",
			"moc_trade_off": "Availability + Partition Tolerance (AP)",
			"detail":        "RPC blocks until consistent — loses availability on node failure. MOC stays available but accepts eventual consistency.",
		},
		"event_log": m.EventLog,
	}

	writeJSON(w, http.StatusOK, comparison)
}

// RunLoadTest handles POST /api/analytics/loadtest
// Runs concurrent RPC and MOC simulations at specified load levels
func RunLoadTest(w http.ResponseWriter, r *http.Request) {
	var req struct {
		LoadLevel int `json:"load_level"` // 100, 500, 1000
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
		return
	}
	if req.LoadLevel <= 0 {
		req.LoadLevel = 100
	}
	if req.LoadLevel > 1000 {
		req.LoadLevel = 1000
	}

	rpcResult := runRPCLoadTest(req.LoadLevel)
	mocResult := runMOCLoadTest(req.LoadLevel)

	store.Global().AppendLoadTestResult(rpcResult)
	store.Global().AppendLoadTestResult(mocResult)

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"load_level": req.LoadLevel,
		"rpc_result": rpcResult,
		"moc_result": mocResult,
		"summary": map[string]interface{}{
			"rpc_faster_by_ms": 0,
			"moc_faster_by_ms": math.Round((rpcResult.AvgLatencyMs-mocResult.AvgLatencyMs)*100) / 100,
			"rpc_success_rate": rpcResult.SuccessRate,
			"moc_success_rate": mocResult.SuccessRate,
		},
	})
}

func runRPCLoadTest(n int) store.LoadTestResult {
	var wg sync.WaitGroup
	latencies := make([]float64, 0, n)
	var mu sync.Mutex
	successes := 0

	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			callStart := time.Now()
			// Simulate RPC: base 30ms + jitter 50ms + contention at high load
			baseDelay := 30 + rand.Intn(50)
			contentionDelay := (n / 100) * 2 // adds 2ms per 100 concurrent
			time.Sleep(time.Duration(baseDelay+contentionDelay) * time.Millisecond)
			latency := float64(time.Since(callStart).Milliseconds())
			mu.Lock()
			latencies = append(latencies, latency)
			if rand.Float64() > 0.05 { // 95% success rate base
				successes++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()

	avg, maxL, minL := calcStats(latencies)
	s := store.Global()
	for _, l := range latencies {
		s.RecordRPCCall(int64(l), true)
	}

	return store.LoadTestResult{
		LoadLevel:     n,
		Protocol:      "RPC",
		AvgLatencyMs:  math.Round(avg*100) / 100,
		MaxLatencyMs:  maxL,
		MinLatencyMs:  minL,
		SuccessRate:   math.Round(float64(successes)/float64(n)*10000) / 100,
		ThroughputRPS: math.Round(float64(n)/elapsed*100) / 100,
		Timestamp:     time.Now(),
	}
}

func runMOCLoadTest(n int) store.LoadTestResult {
	var wg sync.WaitGroup
	latencies := make([]float64, 0, n)
	var mu sync.Mutex
	successes := 0

	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			callStart := time.Now()
			// MOC: fast publish (2-15ms) + async processing, no blocking on consumer
			publishDelay := 2 + rand.Intn(13)
			time.Sleep(time.Duration(publishDelay) * time.Millisecond)
			latency := float64(time.Since(callStart).Milliseconds())
			mu.Lock()
			latencies = append(latencies, latency)
			if rand.Float64() > 0.02 { // 98% success (retries help!)
				successes++
			}
			mu.Unlock()

			// Record to MOC metrics
			store.Global().RecordMOCEvent(int64(latency), false, false)
			store.Global().AppendEventLog(store.EventLogEntry{
				ID:        uuid.New().String(),
				Timestamp: time.Now(),
				Type:      "MOC",
				Event:     "LoadTest",
				LatencyMs: int64(latency),
				Success:   true,
				NodeFrom:  "Analytics",
				NodeTo:    "EventBus",
			})
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()

	avg, maxL, minL := calcStats(latencies)

	return store.LoadTestResult{
		LoadLevel:     n,
		Protocol:      "MOC",
		AvgLatencyMs:  math.Round(avg*100) / 100,
		MaxLatencyMs:  maxL,
		MinLatencyMs:  minL,
		SuccessRate:   math.Round(float64(successes)/float64(n)*10000) / 100,
		ThroughputRPS: math.Round(float64(n)/elapsed*100) / 100,
		Timestamp:     time.Now(),
	}
}

func calcStats(latencies []float64) (avg, max, min float64) {
	if len(latencies) == 0 {
		return 0, 0, 0
	}
	sum := 0.0
	max = latencies[0]
	min = latencies[0]
	for _, l := range latencies {
		sum += l
		if l > max {
			max = l
		}
		if l < min {
			min = l
		}
	}
	avg = sum / float64(len(latencies))
	return math.Round(avg*100) / 100, math.Round(max*100) / 100, math.Round(min*100) / 100
}

// RegisterEventHandlers subscribes analytics to all events for aggregation
func RegisterEventHandlers() {
	bus := eventbus.Global()

	// Consume all events for analytics aggregation
	for _, evtType := range []string{
		eventbus.EventOrderCreated,
		eventbus.EventStockUpdated,
		eventbus.EventShipmentDispatched,
		eventbus.EventDeliveryCompleted,
	} {
		evtTypeCopy := evtType
		bus.Subscribe(evtTypeCopy, func(msg eventbus.Message) error {
			// Analytics just records — always succeeds
			_ = msg
			return nil
		})
	}
}
