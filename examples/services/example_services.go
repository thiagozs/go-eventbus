package main

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/thiagozs/go-eventbus"
	"github.com/thiagozs/go-eventbus/memory"
)

type VideoUploaded struct {
	VideoID string `json:"video_id"`
}

func main() {
	ctx := context.Background()
	// Em produção, troque pelo transporte de um broker
	transport := memory.New(memory.Config{})
	defer transport.Close()

	var wg sync.WaitGroup
	for _, service := range []string{"transcoder", "notifications"} {
		sub, err := eventbus.SubscribeRemote(ctx, transport, "video.uploaded", service,
			func(_ context.Context, e eventbus.Event[VideoUploaded]) error {
				defer wg.Done()
				fmt.Printf("%s: vídeo %s de %s\n", service, e.Payload.VideoID, e.Source)
				return nil
			})
		if err != nil {
			log.Fatal(err)
		}
		defer sub.Close()
		wg.Add(1)
	}

	envelope, err := eventbus.NewEnvelope("uploads", eventbus.Event[VideoUploaded]{
		Type:    "video.uploaded",
		Payload: VideoUploaded{VideoID: "v-42"},
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := transport.Publish(ctx, envelope); err != nil {
		log.Fatal(err)
	}
	wg.Wait()
}
