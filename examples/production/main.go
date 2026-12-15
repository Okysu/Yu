// Command production demonstrates explicit limits, a protected DAG, private
// metrics, queue overload handling and shutdown. It binds only to loopback.
package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	yu "github.com/Okysu/Yu"
)

type principal struct{ Name string }

func main() {
	token := os.Getenv("YU_DEMO_TOKEN")
	if token == "" {
		log.Fatal("set YU_DEMO_TOKEN for the local example")
	}
	// The example has one operator. Substitute the application's identity
	// provider when integrating a real service.
	authenticate := func(req yu.Request) (principal, error) {
		if subtle.ConstantTimeCompare([]byte(req.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			return principal{}, &yu.HTTPError{Status: http.StatusUnauthorized}
		}
		return principal{Name: "operator"}, nil
	}

	e := yu.NewWithConfig(yu.Config{
		ErrorHandler:  yu.JSONErrorHandler,
		BodyLimit:     1 << 20,
		Timeout:       2 * time.Second,
		EnableMetrics: true,
	})
	api := e.Group("/api", yu.RequireAuthBeforeBody(authenticate))
	api.POST("/jobs/:id",
		yu.PartitionBy(func(req yu.Request) string { return req.Param("id") }, 8),
		yu.WithPartitionQueue(32, true),
		func(req yu.Request, user principal) yu.Response {
			return yu.JSON(200, map[string]string{"id": req.Param("id"), "user": user.Name})
		},
	)
	api.GET("/metrics", func(principal) yu.Response { return yu.JSON(200, e.Metrics()) })

	server := &http.Server{
		Addr:              "127.0.0.1:8080",
		Handler:           e,
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	stopped := make(chan error, 1)
	go func() { stopped <- server.ListenAndServe() }()
	select {
	case err := <-stopped:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	case <-ctx.Done():
		stop()
	}

	drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(drain); err != nil {
		log.Printf("HTTP shutdown: %v", err)
	}
	if err := e.Shutdown(drain); err != nil {
		log.Printf("Yu shutdown: %v", err)
	}
}
