package httpapi

import (
	"net/http"

	"cloudcommx/backend/internal/nodes/analytics"
	"cloudcommx/backend/internal/nodes/order"
	"cloudcommx/backend/internal/nodes/shipment"
	"cloudcommx/backend/internal/nodes/warehouse"

	"github.com/gorilla/mux"
)

func newBaseRouter(label string) *mux.Router {
	r := mux.NewRouter()
	r.Use(corsMiddleware)
	r.PathPrefix("/").HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}).Methods(http.MethodOptions)
	r.HandleFunc("/healthz", healthz).Methods(http.MethodGet)
	r.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.Write([]byte("CloudCommX — " + label + "\n"))
	}).Methods(http.MethodGet)
	return r
}

func NewSystem1Router() http.Handler {
	r := newBaseRouter("System 1: Order & Warehouse")

	orders := r.PathPrefix("/api/orders").Subrouter()
	orders.HandleFunc("", order.CreateOrder).Methods(http.MethodPost)
	orders.HandleFunc("", order.ListOrders).Methods(http.MethodGet)
	orders.HandleFunc("/{id}", order.GetOrder).Methods(http.MethodGet)

	wh := r.PathPrefix("/api/warehouse").Subrouter()
	wh.HandleFunc("/stock", warehouse.GetStock).Methods(http.MethodGet)
	wh.HandleFunc("/stock", warehouse.UpdateStock).Methods(http.MethodPost)
	wh.HandleFunc("/crash", warehouse.SimulateCrash).Methods(http.MethodPost)
	wh.HandleFunc("/recover", warehouse.RecoverWarehouse).Methods(http.MethodPost)
	wh.HandleFunc("/status", warehouse.Status).Methods(http.MethodGet)

	return r
}

func NewSystem2Router() http.Handler {
	r := newBaseRouter("System 2: Shipment & Analytics")

	sh := r.PathPrefix("/api/shipments").Subrouter()
	sh.HandleFunc("", shipment.ListShipments).Methods(http.MethodGet)
	sh.HandleFunc("", shipment.DispatchShipment).Methods(http.MethodPost)
	sh.HandleFunc("/{id}", shipment.TrackShipment).Methods(http.MethodGet)
	sh.HandleFunc("/{id}/deliver", shipment.DeliverShipment).Methods(http.MethodPost)

	an := r.PathPrefix("/api/analytics").Subrouter()
	an.HandleFunc("/metrics", analytics.GetMetrics).Methods(http.MethodGet)
	an.HandleFunc("/comparison", analytics.GetComparison).Methods(http.MethodGet)
	an.HandleFunc("/loadtest", analytics.RunLoadTest).Methods(http.MethodPost)

	return r
}

func NewRouter() http.Handler {
	r := newBaseRouter("Distributed Warehouse & Supply Chain API")

	orders := r.PathPrefix("/api/orders").Subrouter()
	orders.HandleFunc("", order.CreateOrder).Methods(http.MethodPost)
	orders.HandleFunc("", order.ListOrders).Methods(http.MethodGet)
	orders.HandleFunc("/{id}", order.GetOrder).Methods(http.MethodGet)

	wh := r.PathPrefix("/api/warehouse").Subrouter()
	wh.HandleFunc("/stock", warehouse.GetStock).Methods(http.MethodGet)
	wh.HandleFunc("/stock", warehouse.UpdateStock).Methods(http.MethodPost)
	wh.HandleFunc("/crash", warehouse.SimulateCrash).Methods(http.MethodPost)
	wh.HandleFunc("/recover", warehouse.RecoverWarehouse).Methods(http.MethodPost)
	wh.HandleFunc("/status", warehouse.Status).Methods(http.MethodGet)

	sh := r.PathPrefix("/api/shipments").Subrouter()
	sh.HandleFunc("", shipment.ListShipments).Methods(http.MethodGet)
	sh.HandleFunc("", shipment.DispatchShipment).Methods(http.MethodPost)
	sh.HandleFunc("/{id}", shipment.TrackShipment).Methods(http.MethodGet)
	sh.HandleFunc("/{id}/deliver", shipment.DeliverShipment).Methods(http.MethodPost)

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
