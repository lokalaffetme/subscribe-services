package main

import (
	"TZ1/internal/app"
	"log"
)

func main() {
	application, err := app.NewApp()
	if err != nil {
		log.Fatalf("Failed to create main: %v", err)
	}

	if err := application.Run(); err != nil {
		log.Fatalf("App run error: %v", err)
	}
}
