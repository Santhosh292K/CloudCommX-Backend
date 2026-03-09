package analytics

import (
	"encoding/json"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"cloudcommx/backend/internal/eventbus"
	"cloudcommx/backend/internal/rpc"
	"cloudcommx/backend/internal/store"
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
	mocAvg := m.MOCAvgLatencyMs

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
			"rpc_avg_ms":       math.Round(rpcResult.AvgLatencyMs*100) / 100,
			"moc_avg_ms":       math.Round(mocResult.AvgLatencyMs*1000) / 1000,
			"moc_faster_by_ms": math.Round((rpcResult.AvgLatencyMs-mocResult.AvgLatencyMs)*100) / 100,
			"rpc_success_rate": rpcResult.SuccessRate,
			"moc_success_rate": mocResult.SuccessRate,
			"rpc_dropped":      int64(req.LoadLevel) - int64(rpcResult.SuccessRate/100*float64(req.LoadLevel)),
			"moc_dropped":      int64(req.LoadLevel) - int64(mocResult.SuccessRate/100*float64(req.LoadLevel)),
		},
	})
}

func runRPCLoadTest(n int) store.LoadTestResult {
	var wg sync.WaitGroup
	latencies := make([]float64, n)
	var failCount int64

	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			callStart := time.Now()
			_, err := rpc.CheckStock("Laptop Pro X1", 1)
			latencies[idx] = float64(time.Since(callStart).Milliseconds())
			if err != nil {
				atomic.AddInt64(&failCount, 1)
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()

	successes := int64(n) - failCount
	avg, maxL, minL := calcStats(latencies)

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
	bus := eventbus.Global()
	latencies := make([]float64, 0, n)
	dropped := 0

	start := time.Now()
	for i := 0; i < n; i++ {
		callStart := time.Now()
		ok := bus.Publish(eventbus.EventOrderCreated, map[string]interface{}{
			"load_test": true,
			"index":     i,
		})
		latency := float64(time.Since(callStart).Nanoseconds()) / 1e6
		latencies = append(latencies, latency)
		if !ok {
			dropped++
		}
	}
	elapsed := time.Since(start).Seconds()

	successes := n - dropped
	avg, maxL, minL := calcStats(latencies)

	return store.LoadTestResult{
		LoadLevel:     n,
		Protocol:      "MOC",
		AvgLatencyMs:  math.Round(avg*1000) / 1000,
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
