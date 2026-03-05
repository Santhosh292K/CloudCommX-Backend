package rpc

import (
	"errors"
	"log"
	"math/rand"
	"time"

	"cloudcommx/backend/internal/store"

	"github.com/google/uuid"
)

// RPCCall simulates a synchronous gRPC-style call between nodes.
// It blocks the caller, injects configurable network latency, and can timeout.
type RPCCall struct {
	Method   string
	NodeFrom string
	NodeTo   string
}

// Invoke executes the RPC call synchronously (blocking).
// baseLatencyMs: simulated base network latency
// jitterMs: random additional jitter
// Returns an error if the target node is unavailable (simulating timeout/unavailability).
func (r RPCCall) Invoke(baseLatencyMs, jitterMs int, fn func() error) error {
	start := time.Now()

	// Simulate network transmission delay (blocking!)
	jitter := time.Duration(rand.Intn(jitterMs+1)) * time.Millisecond
	totalDelay := time.Duration(baseLatencyMs)*time.Millisecond + jitter
	time.Sleep(totalDelay)

	s := store.Global()

	// Check if target node (warehouse) is online for warehouse-bound RPCs
	if r.NodeTo == "Warehouse" && !s.IsWarehouseOnline() {
		elapsed := time.Since(start).Milliseconds()
		s.RecordRPCCall(elapsed, false)
		s.AppendEventLog(store.EventLogEntry{
			ID:        uuid.New().String(),
			Timestamp: time.Now(),
			Type:      "RPC",
			Event:     r.Method,
			LatencyMs: elapsed,
			Success:   false,
			NodeFrom:  r.NodeFrom,
			NodeTo:    r.NodeTo,
		})
		log.Printf("[RPC] FAILED %s -> %s::%s (warehouse offline)", r.NodeFrom, r.NodeTo, r.Method)
		return errors.New("RPC timeout: target node unavailable (warehouse crashed)")
	}

	// Execute the actual call
	err := fn()
	elapsed := time.Since(start).Milliseconds()
	success := err == nil

	s.RecordRPCCall(elapsed, success)
	s.AppendEventLog(store.EventLogEntry{
		ID:        uuid.New().String(),
		Timestamp: time.Now(),
		Type:      "RPC",
		Event:     r.Method,
		LatencyMs: elapsed,
		Success:   success,
		NodeFrom:  r.NodeFrom,
		NodeTo:    r.NodeTo,
	})

	if success {
		log.Printf("[RPC] OK %s -> %s::%s (%dms)", r.NodeFrom, r.NodeTo, r.Method, elapsed)
	} else {
		log.Printf("[RPC] ERR %s -> %s::%s (%dms): %v", r.NodeFrom, r.NodeTo, r.Method, elapsed, err)
	}

	return err
}

// StockCheckRequest is the RPC request payload for stock validation
type StockCheckRequest struct {
	Product  string
	Quantity int
}

// StockCheckResponse is the RPC response payload
type StockCheckResponse struct {
	Available bool
	Remaining int
	Message   string
}

// CheckStock performs a synchronous stock check RPC call to the Warehouse node
func CheckStock(product string, quantity int) (*StockCheckResponse, error) {
	call := RPCCall{
		Method:   "CheckStock",
		NodeFrom: "Order Management",
		NodeTo:   "Warehouse",
	}

	var resp *StockCheckResponse
	err := call.Invoke(30, 50, func() error {
		s := store.Global()
		item, ok := s.GetStock(product)
		if !ok {
			resp = &StockCheckResponse{Available: false, Message: "product not found in warehouse"}
			return nil
		}
		available := item.Quantity >= quantity && (item.Quantity-item.Reserved) >= quantity
		remaining := item.Quantity
		msg := "stock sufficient"
		if !available {
			msg = "insufficient stock"
		}
		resp = &StockCheckResponse{Available: available, Remaining: remaining, Message: msg}
		return nil
	})

	return resp, err
}

// ApproveShipmentRequest is the RPC payload for shipment approval
type ApproveShipmentRequest struct {
	OrderID  string
	Product  string
	Quantity int
}

// ApproveShipmentResponse is the RPC response
type ApproveShipmentResponse struct {
	Approved bool
	Message  string
}

// ApproveShipment is a synchronous RPC call from Shipment node -> Warehouse node
func ApproveShipment(orderID, product string, quantity int) (*ApproveShipmentResponse, error) {
	call := RPCCall{
		Method:   "ApproveShipment",
		NodeFrom: "Shipment & Tracking",
		NodeTo:   "Warehouse",
	}

	var resp *ApproveShipmentResponse
	err := call.Invoke(25, 40, func() error {
		s := store.Global()
		ok := s.UpdateStock(product, -quantity)
		if !ok {
			resp = &ApproveShipmentResponse{Approved: false, Message: "stock deduction failed"}
			return nil
		}
		resp = &ApproveShipmentResponse{Approved: true, Message: "shipment approved, stock deducted"}
		return nil
	})

	return resp, err
}

// GetMetricsRPC is a direct synchronous metrics query from Analytics node -> any node
func GetMetricsRPC() (*store.MetricsSnapshot, error) {
	call := RPCCall{
		Method:   "GetMetrics",
		NodeFrom: "Analytics",
		NodeTo:   "All Nodes",
	}

	var snap *store.MetricsSnapshot
	err := call.Invoke(10, 20, func() error {
		s := store.Global()
		m := s.GetMetrics()
		snap = &m
		return nil
	})
	return snap, err
}
