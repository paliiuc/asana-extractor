package main

import (
	"context"
	"log"

	"github.com/paliiuc/asana-extractor/internal/asana"
	"github.com/paliiuc/asana-extractor/internal/config"
	"github.com/paliiuc/asana-extractor/internal/extract"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	client := asana.New(asana.Config{
		BaseURL:       cfg.BaseURL,
		Token:         cfg.Token,
		PageLimit:     cfg.PageLimit,
		UserFields:    cfg.UserFields,
		ProjectFields: cfg.ProjectFields,
		RetryMax:      cfg.RetryMax,
		RetryWaitMin:  cfg.RetryWaitMin,
		RetryWaitMax:  cfg.RetryWaitMax,
	})

	ex := extract.New(client, cfg.OutputDir)
	if err := ex.Run(context.Background()); err != nil {
		log.Fatalf("extract: %v", err)
	}
	log.Println("extraction complete")
}
