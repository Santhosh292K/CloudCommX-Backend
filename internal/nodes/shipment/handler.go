package shipment

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"cloudcommx/backend/internal/eventbus"
	"cloudcommx/backend/internal/rpc"
	"cloudcommx/backend/internal/store"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
)

func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

type dispatchRequest struct {
	OrderID      string `json:"order_id"`
	CustomerName string `json:"customer_name"`
	Product      string `json:"product"`
	Quantity     int    `json:"quantity"`
	// If true, uses eventual consistency (delayed state update)
	EventualConsistency bool `json:"eventual_consistency"`
}

// DispatchShipment handles POST /api/shipments
// Uses RPC for shipment confirmation with Warehouse, then publishes MOC event
func DispatchShipment(w http.ResponseWriter, r *http.Request) {
	var req dispatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
		return
	}
	if req.OrderID == "" || req.Product == "" || req.Quantity <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "order_id, product, quantity required"})
		return
	}

	// === RPC: Shipment confirmation call to Warehouse (blocking) ===
	approvalResp, err := rpc.ApproveShipment(req.OrderID, req.Product, req.Quantity)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]interface{}{
			"error":   "shipment RPC approval failed: " + err.Error(),
			"rpc_err": true,
		})
		return
	}
	if !approvalResp.Approved {
		writeJSON(w, http.StatusConflict, map[string]interface{}{
			"error":    approvalResp.Message,
			"approved": false,
		})
		return
	}

	shipment := &store.Shipment{
		ID:           uuid.New().String(),
		OrderID:      req.OrderID,
		CustomerName: req.CustomerName,
		Product:      req.Product,
		Quantity:     req.Quantity,
		Status:       store.ShipmentDispatched,
		DispatchedAt: time.Now(),
		TrackingEvents: []store.TrackingEvent{
			{Timestamp: time.Now(), Event: "Dispatched from warehouse", Location: "Regional Hub A"},
		},
	}

	delayMs := 0
	if req.EventualConsistency {
		delayMs = 1500 // 1.5s artificial delay = eventual consistency
		shipment.EventualConsistencyDelay = delayMs
	}

	store.Global().SaveShipment(shipment)

	// Update linked order status
	if order, ok := store.Global().GetOrder(req.OrderID); ok {
		order.Status = store.OrderShipped
		order.UpdatedAt = time.Now()
		store.Global().SaveOrder(order)
	}

	// Publish ShipmentDispatched event to MOC bus (async, non-blocking)
	go func() {
		if delayMs > 0 {
			time.Sleep(time.Duration(delayMs) * time.Millisecond) // eventual consistency delay
		}
		eventbus.Global().Publish(eventbus.EventShipmentDispatched, map[string]interface{}{
			"shipment_id": shipment.ID,
			"order_id":    shipment.OrderID,
			"product":     shipment.Product,
			"quantity":    shipment.Quantity,
			"timestamp":   time.Now(),
		})
	}()

	writeJSON(w, http.StatusCreated, map[string]interface{}{
		"shipment":             shipment,
		"approval":             approvalResp,
		"eventual_consistency": req.EventualConsistency,
		"event_delay_ms":       delayMs,
	})
}

// TrackShipment handles GET /api/shipments/{id}
func TrackShipment(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	sh, ok := store.Global().GetShipment(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "shipment not found"})
		return
	}
	writeJSON(w, http.StatusOK, sh)
}

// ListShipments handles GET /api/shipments
func ListShipments(w http.ResponseWriter, r *http.Request) {
	shipments := store.Global().GetAllShipments()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"shipments": shipments,
		"count":     len(shipments),
	})
}

// DeliverShipment handles POST /api/shipments/{id}/deliver
func DeliverShipment(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]
	sh, ok := store.Global().GetShipment(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "shipment not found"})
		return
	}

	now := time.Now()
	sh.Status = store.ShipmentDelivered
	sh.DeliveredAt = &now
	sh.TrackingEvents = append(sh.TrackingEvents,
		store.TrackingEvent{Timestamp: time.Now(), Event: "Out for delivery", Location: "Local Courier"},
		store.TrackingEvent{Timestamp: time.Now(), Event: "Delivered to customer", Location: "Destination"},
	)
	store.Global().SaveShipment(sh)

	// Update order status
	if order, ok := store.Global().GetOrder(sh.OrderID); ok {
		order.Status = store.OrderDelivered
		order.UpdatedAt = time.Now()
		store.Global().SaveOrder(order)
	}

	// Publish DeliveryCompleted event (non-blocking MOC)
	eventbus.Global().Publish(eventbus.EventDeliveryCompleted, map[string]interface{}{
		"shipment_id":   sh.ID,
		"order_id":      sh.OrderID,
		"customer_name": sh.CustomerName,
		"timestamp":     time.Now(),
	})

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"message":  "shipment delivered",
		"shipment": sh,
	})
}

// RegisterEventHandlers subscribes shipment handlers to MOC events
func RegisterEventHandlers() {
	eventbus.Global().Subscribe(eventbus.EventShipmentDispatched, func(msg eventbus.Message) error {
		payload, ok := msg.Payload.(map[string]interface{})
		if !ok {
			return errors.New("invalid payload")
		}

		shipmentID, _ := payload["shipment_id"].(string)
		if shipmentID == "" {
			return nil
		}

		// Simulate delayed processing for eventual consistency
		sh, ok := store.Global().GetShipment(shipmentID)
		if !ok {
			return nil
		}

		// Add in-transit tracking event
		sh.TrackingEvents = append(sh.TrackingEvents, store.TrackingEvent{
			Timestamp: time.Now(),
			Event:     "In transit — event processed asynchronously",
			Location:  "Distribution Center",
		})
		sh.Status = store.ShipmentInTransit
		store.Global().SaveShipment(sh)
		return nil
	})
}
