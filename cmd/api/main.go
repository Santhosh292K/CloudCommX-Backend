package main

import (
	"log"
	"net/http"
	"os"

	"cloudcommx/backend/internal/db"
	"cloudcommx/backend/internal/eventbus"
	"cloudcommx/backend/internal/httpapi"
	"cloudcommx/backend/internal/nodes/analytics"
	"cloudcommx/backend/internal/nodes/shipment"
	"cloudcommx/backend/internal/nodes/warehouse"
	"cloudcommx/backend/internal/store"
)

func main() {
	database, err := db.Connect()
	if err != nil {
		log.Fatal("failed to connect to database:", err)
	}
	if err := db.Migrate(database); err != nil {
		log.Fatal("migration failed:", err)
	}
	store.Init(database)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	// Start the MOC event bus dispatcher
	bus := eventbus.Global()
	bus.Start()

	// Register all MOC event handlers (consumers) for each node
	warehouse.RegisterEventHandlers()
	shipment.RegisterEventHandlers()
	analytics.RegisterEventHandlers()

	srv := &http.Server{
		Addr:    ":" + port,
		Handler: httpapi.NewRouter(),
	}

	log.Printf("CloudCommX backend running on http://localhost:%s", port)
	log.Printf("Nodes: Order Management | Warehouse | Shipment & Tracking | Analytics")
	log.Printf("RPC endpoints: /api/orders (stock check) | /api/shipments (approval)")
	log.Printf("MOC events:    OrderCreated | StockUpdated | ShipmentDispatched | DeliveryCompleted")

	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
