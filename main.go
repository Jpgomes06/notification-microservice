package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/sirupsen/logrus"

	"notification-microservice/internal/application"
)

func main() {
	if err := run(); err != nil {
		logrus.Errorf("Application stopped unexpectedly: %v", err)
		os.Exit(1)
	}
}

func run() (runErr error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	app := application.NewApp().BuildConfiguration()
	if err := app.BuildResources(ctx); err != nil {
		return fmt.Errorf("build application resources: %w", err)
	}
	defer func() {
		if err := app.Close(context.Background()); err != nil {
			if runErr == nil {
				runErr = fmt.Errorf("close application resources: %w", err)
			}
		}
	}()

	if err := app.Run(ctx); err != nil {
		return err
	}
	return nil
}
