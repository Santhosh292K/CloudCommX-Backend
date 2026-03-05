package main

import (
	"log"
	"net/http"
	"os"

	"cloudcommx/backend/internal/db"
	"cloudcommx/backend/internal/eventbus"
	"cloudcommx/backend/internal/httpapi"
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
		port = "8081"
	}

	bus := eventbus.Global()
	bus.Start()

	warehouse.RegisterEventHandlers()

	srv := &http.Server{
		Addr:    ":" + port,
		Handler: httpapi.NewSystem1Router(),
	}

	log.Printf("CloudCommX System 1 running on http://localhost:%s", port)
	log.Printf("Nodes: Order Management | Warehouse")
	log.Printf("Routes: /api/orders | /api/warehouse")

	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
