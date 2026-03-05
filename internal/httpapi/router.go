package httpapi

import (
	"net/http"

	"cloudcommx/backend/internal/nodes/analytics"
	"cloudcommx/backend/internal/nodes/order"
	"cloudcommx/backend/internal/nodes/shipment"
	"cloudcommx/backend/internal/nodes/warehouse"

	"github.com/gorilla/mux"
)

func NewRouter() http.Handler {
	r := mux.NewRouter()

	// CORS middleware
	r.Use(corsMiddleware)

	// Health check
	r.HandleFunc("/healthz", healthz).Methods(http.MethodGet)
	r.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.Write([]byte("CloudCommX — Distributed Warehouse & Supply Chain API\n"))
	}).Methods(http.MethodGet)

	// ─── Member 1: Order Management Node ─────────────────────────────────
	// RPC: stock validation (blocking)
	// MOC: publishes OrderCreated, consumes ShipmentStatus
	orders := r.PathPrefix("/api/orders").Subrouter()
	orders.HandleFunc("", order.CreateOrder).Methods(http.MethodPost)
	orders.HandleFunc("", order.ListOrders).Methods(http.MethodGet)
	orders.HandleFunc("/{id}", order.GetOrder).Methods(http.MethodGet)

	// ─── Member 2: Warehouse Node ─────────────────────────────────────────
	// RPC: receives stock check & shipment approval calls
	// MOC: publishes StockUpdated, consumes OrderCreated
	wh := r.PathPrefix("/api/warehouse").Subrouter()
	wh.HandleFunc("/stock", warehouse.GetStock).Methods(http.MethodGet)
	wh.HandleFunc("/stock", warehouse.UpdateStock).Methods(http.MethodPost)
	wh.HandleFunc("/crash", warehouse.SimulateCrash).Methods(http.MethodPost)
	wh.HandleFunc("/recover", warehouse.RecoverWarehouse).Methods(http.MethodPost)
	wh.HandleFunc("/status", warehouse.Status).Methods(http.MethodGet)

	// ─── Member 3: Shipment & Tracking Node ──────────────────────────────
	// RPC: confirmation call to warehouse
	// MOC: consumes ShipmentDispatched, publishes DeliveryCompleted
	sh := r.PathPrefix("/api/shipments").Subrouter()
	sh.HandleFunc("", shipment.ListShipments).Methods(http.MethodGet)
	sh.HandleFunc("", shipment.DispatchShipment).Methods(http.MethodPost)
	sh.HandleFunc("/{id}", shipment.TrackShipment).Methods(http.MethodGet)
	sh.HandleFunc("/{id}/deliver", shipment.DeliverShipment).Methods(http.MethodPost)

	// ─── Member 4: Analytics & Monitoring Node ────────────────────────────
	// RPC: direct metrics query
	// MOC: consumes Order, Stock & Shipment events
	an := r.PathPrefix("/api/analytics").Subrouter()
	an.HandleFunc("/metrics", analytics.GetMetrics).Methods(http.MethodGet)
	an.HandleFunc("/comparison", analytics.GetComparison).Methods(http.MethodGet)
	an.HandleFunc("/loadtest", analytics.RunLoadTest).Methods(http.MethodPost)

	return r
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
