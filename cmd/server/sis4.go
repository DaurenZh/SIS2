package main

import (
	"fmt"
	"log"
	"os"
	"strconv"

	"github.com/DaurenZh/SIS2/internal/cache"
	"github.com/DaurenZh/SIS2/internal/service"
)

func configureSIS4(svc *service.Server) (bool, error) {
	async, err := strconv.ParseBool(env("ASYNC_IMAGE_PROCESSING", "false"))
	if err != nil {
		return false, fmt.Errorf("ASYNC_IMAGE_PROCESSING: %w", err)
	}
	if async {
		svc.EnableAsyncProcessing()
		log.Print("asynchronous image processing enabled")
	}
	url := os.Getenv("REDIS_URL")
	if url == "" {
		return false, nil
	}
	store, err := cache.Open(cache.Config{URL: url, Namespace: os.Getenv("REDIS_NAMESPACE")})
	if err != nil {
		return false, fmt.Errorf("configure image cache: %w", err)
	}
	if err := svc.EnableCache(store); err != nil {
		store.Close()
		return false, err
	}
	log.Print("Redis image cache enabled")
	return true, nil
}
