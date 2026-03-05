package order

import (
	"encoding/json"
	"net/http"
	"time"

	"cloudcommx/backend/internal/eventbus"
	"cloudcommx/backend/internal/rpc"
	"cloudcommx/backend/internal/store"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
)

type createOrderRequest struct {
	CustomerName string `json:"customer_name"`
	Product      string `json:"product"`
	Quantity     int    `json:"quantity"`
}

type createOrderResponse struct {
	Order        *store.Order            `json:"order"`
	StockCheck   *rpc.StockCheckResponse `json:"stock_check"`
	RPCLatencyMs int64                   `json:"rpc_latency_ms"`
	Error        string                  `json:"error,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

// CreateOrder handles POST /api/orders
// Performs a SYNCHRONOUS RPC call to Warehouse to validate stock (blocking!)
// Then publishes OrderCreated event to the MOC event bus (async)
func CreateOrder(w http.ResponseWriter, r *http.Request) {
	var req createOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
		return
	}
	if req.CustomerName == "" || req.Product == "" || req.Quantity <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "customer_name, product, and quantity are required"})
		return
	}

	// === STEP 1: RPC Call to Warehouse (BLOCKING - synchronous stock check) ===
	rpcStart := time.Now()
	stockResp, rpcErr := rpc.CheckStock(req.Product, req.Quantity)
	rpcLatencyMs := time.Since(rpcStart).Milliseconds()

	order := &store.Order{
		ID:           uuid.New().String(),
		CustomerName: req.CustomerName,
		Product:      req.Product,
		Quantity:     req.Quantity,
		CreatedAt:    time.Now(),
		UpdatedAt:    time.Now(),
		RPCLatencyMs: rpcLatencyMs,
	}

	if rpcErr != nil {
		order.Status = store.OrderRejected
		order.Notes = "RPC failed: " + rpcErr.Error()
		store.Global().SaveOrder(order)
		writeJSON(w, http.StatusServiceUnavailable, createOrderResponse{
			Order:        order,
			RPCLatencyMs: rpcLatencyMs,
			Error:        rpcErr.Error(),
		})
		return
	}

	if !stockResp.Available {
		order.Status = store.OrderRejected
		order.Notes = "Stock check failed: " + stockResp.Message
		store.Global().SaveOrder(order)
		writeJSON(w, http.StatusConflict, createOrderResponse{
			Order:        order,
			StockCheck:   stockResp,
			RPCLatencyMs: rpcLatencyMs,
			Error:        stockResp.Message,
		})
		return
	}

	// Stock available — approve order
	order.Status = store.OrderApproved
	order.Notes = stockResp.Message
	order.EventPublished = true
	store.Global().SaveOrder(order)

	// === STEP 2: Publish OrderCreated event to MOC bus (NON-BLOCKING) ===
	eventbus.Global().Publish(eventbus.EventOrderCreated, map[string]interface{}{
		"order_id":      order.ID,
		"customer_name": order.CustomerName,
		"product":       order.Product,
		"quantity":      order.Quantity,
		"timestamp":     time.Now(),
	})

	writeJSON(w, http.StatusCreated, createOrderResponse{
		Order:        order,
		StockCheck:   stockResp,
		RPCLatencyMs: rpcLatencyMs,
	})
}

// ListOrders handles GET /api/orders
func ListOrders(w http.ResponseWriter, r *http.Request) {
	orders := store.Global().GetAllOrders()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"orders": orders,
		"count":  len(orders),
	})
}

// GetOrder handles GET /api/orders/{id}
func GetOrder(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	order, ok := store.Global().GetOrder(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "order not found"})
		return
	}
	writeJSON(w, http.StatusOK, order)
}
