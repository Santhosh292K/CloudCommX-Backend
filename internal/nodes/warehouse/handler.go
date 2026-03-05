package warehouse

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"cloudcommx/backend/internal/eventbus"
	"cloudcommx/backend/internal/store"
)

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

// GetStock handles GET /api/warehouse/stock
func GetStock(w http.ResponseWriter, r *http.Request) {
	items := store.Global().GetAllStock()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"stock":       items,
		"count":       len(items),
		"node_status": getNodeStatus(),
	})
}

// UpdateStock handles POST /api/warehouse/stock
func UpdateStock(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Product  string `json:"product"`
		Quantity int    `json:"quantity"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
		return
	}

	s := store.Global()
	if !s.IsWarehouseOnline() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "warehouse node is offline (simulated crash)",
		})
		return
	}

	s.Mu.Lock()
	item, ok := s.Stock[req.Product]
	if !ok {
		s.Stock[req.Product] = &store.StockItem{
			Product:   req.Product,
			Quantity:  req.Quantity,
			UpdatedAt: time.Now(),
		}
	} else {
		item.Quantity = req.Quantity
		item.UpdatedAt = time.Now()
	}
	s.Mu.Unlock()

	// Publish StockUpdated event to MOC bus (async, non-blocking)
	eventbus.Global().Publish(eventbus.EventStockUpdated, map[string]interface{}{
		"product":   req.Product,
		"quantity":  req.Quantity,
		"timestamp": time.Now(),
	})

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"message": "stock updated",
		"product": req.Product,
	})
}

// SimulateCrash handles POST /api/warehouse/crash
func SimulateCrash(w http.ResponseWriter, r *http.Request) {
	var req struct {
		DurationSeconds int `json:"duration_seconds"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.DurationSeconds <= 0 {
		req.DurationSeconds = 8
	}

	store.Global().SimulateWarehouseCrash(time.Duration(req.DurationSeconds) * time.Second)

	go func() {
		time.Sleep(time.Duration(req.DurationSeconds) * time.Second)
		store.Global().RecoverWarehouse()
	}()

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"message":          "warehouse node crash simulated",
		"duration_seconds": req.DurationSeconds,
		"recover_at":       time.Now().Add(time.Duration(req.DurationSeconds) * time.Second),
	})
}

// RecoverWarehouse handles POST /api/warehouse/recover
func RecoverWarehouse(w http.ResponseWriter, r *http.Request) {
	store.Global().RecoverWarehouse()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"message": "warehouse node recovered",
	})
}

// Status handles GET /api/warehouse/status
func Status(w http.ResponseWriter, r *http.Request) {
	s := store.Global()
	online := s.IsWarehouseOnline()
	status := "online"
	if !online {
		status = "crashed"
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"status":      status,
		"online":      online,
		"crash_until": s.WarehouseCrashUntil,
		"stock_count": len(s.Stock),
		"node":        "Warehouse Node",
		"role":        "Manages regional inventory",
	})
}

func getNodeStatus() string {
	if store.Global().IsWarehouseOnline() {
		return "online"
	}
	return "crashed"
}

// RegisterEventHandlers subscribes warehouse handlers to MOC events
func RegisterEventHandlers() {
	bus := eventbus.Global()

	bus.Subscribe(eventbus.EventOrderCreated, func(msg eventbus.Message) error {
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return errors.New("invalid payload type")
		}

		s := store.Global()
		if !s.IsWarehouseOnline() {
			return errors.New("warehouse offline - message will be retried")
		}

		product, _ := payload["product"].(string)
		quantityF, _ := payload["quantity"].(float64)
		quantity := int(quantityF)

		if product != "" && quantity > 0 {
			s.Mu.Lock()
			if item, exists := s.Stock[product]; exists {
				item.Reserved += quantity
				if item.Reserved > item.Quantity {
					item.Reserved = item.Quantity
				}
			}
			s.Mu.Unlock()
		}
		return nil
	})
}
