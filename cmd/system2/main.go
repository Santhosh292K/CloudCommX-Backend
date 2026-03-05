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
		port = "8082"
	}

	bus := eventbus.Global()
	bus.Start()

	shipment.RegisterEventHandlers()
	analytics.RegisterEventHandlers()

	srv := &http.Server{
		Addr:    ":" + port,
		Handler: httpapi.NewSystem2Router(),
	}

	log.Printf("CloudCommX System 2 running on http://localhost:%s", port)
	log.Printf("Nodes: Shipment & Tracking | Analytics")
	log.Printf("Routes: /api/shipments | /api/analytics")

	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
