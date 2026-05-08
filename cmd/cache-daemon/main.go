package main

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"nfs-tmpfs-cache/internal/cache"
)

func main() {
	cfg := cache.Config{
		NFSRoot:          getenv("NFS_ROOT", "/exports/data"),
		CacheRoot:        getenv("CACHE_ROOT", "/dev/shm/nfs-cache"),
		MaxCacheBytes:    getenvInt64("MAX_CACHE_BYTES", 12*1024*1024*1024),
		HighWatermark:    getenvFloat("HIGH_WATERMARK", 0.85),
		LowWatermark:     getenvFloat("LOW_WATERMARK", 0.70),
		MaxFileSizeBytes: getenvInt64("MAX_FILE_BYTES", 256*1024*1024),
		RefreshWorkers:   int(getenvInt64("REFRESH_WORKERS", 4)),
	}
	mgr, err := cache.NewManager(cfg)
	if err != nil {
		log.Fatal(err)
	}

	http.HandleFunc("/event", func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		var ev cache.Event
		if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mgr.OnEvent(ev)
		w.WriteHeader(http.StatusAccepted)
	})

	http.HandleFunc("/read", func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Query().Get("path")
		f, source, err := mgr.Read(context.Background(), path)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		defer f.Close()
		w.Header().Set("X-Cache-Source", source)
		_, _ = io.Copy(w, f)
	})

	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for range t.C {
			if err := mgr.EvictIfNeeded(); err != nil {
				log.Printf("evict error: %v", err)
			}
		}
	}()

	log.Println("cache daemon listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func getenvInt64(k string, d int64) int64 {
	if v := os.Getenv(k); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err == nil {
			return n
		}
	}
	return d
}

func getenvFloat(k string, d float64) float64 {
	if v := os.Getenv(k); v != "" {
		n, err := strconv.ParseFloat(v, 64)
		if err == nil {
			return n
		}
	}
	return d
}
