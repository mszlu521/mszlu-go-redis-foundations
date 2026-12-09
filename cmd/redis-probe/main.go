package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	address := os.Getenv("REDIS_ADDR")
	if address == "" {
		return fmt.Errorf("set REDIS_ADDR to the local course Redis address")
	}

	client := redis.NewClient(&redis.Options{
		Addr:         address,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("Redis is not reachable at %s: %w", address, err)
	}

	return demonstrateDataTypes(ctx, client)
}

func demonstrateDataTypes(ctx context.Context, client *redis.Client) error {
	const prefix = "course:types:task:202:"
	titleKey := prefix + "title"
	summaryKey := prefix + "summary"
	eventsKey := prefix + "events"
	labelsKey := prefix + "labels"

	// 只清理本程序拥有的四个固定实验键，使重复运行结果一致。
	if err := client.Del(ctx, titleKey, summaryKey, eventsKey, labelsKey).Err(); err != nil {
		return fmt.Errorf("reset course keys: %w", err)
	}
	if err := client.Set(ctx, titleKey, "检查 Redis 数据类型", 0).Err(); err != nil {
		return fmt.Errorf("write task title: %w", err)
	}
	titleType, err := client.Type(ctx, titleKey).Result()
	if err != nil {
		return fmt.Errorf("read title type: %w", err)
	}
	title, err := client.Get(ctx, titleKey).Result()
	if err != nil {
		return fmt.Errorf("read task title: %w", err)
	}
	fmt.Printf("title type=%s value=%q\n", titleType, title)

	if err := client.HSet(ctx, summaryKey,
		"title", title,
		"status", "open",
		"owner", "learner-a",
	).Err(); err != nil {
		return fmt.Errorf("write task fields: %w", err)
	}
	status, err := client.HGet(ctx, summaryKey, "status").Result()
	if err != nil {
		return fmt.Errorf("read task status: %w", err)
	}
	summaryType, err := client.Type(ctx, summaryKey).Result()
	if err != nil {
		return fmt.Errorf("read summary type: %w", err)
	}
	fmt.Printf("summary type=%s status=%s\n", summaryType, status)

	if err := client.RPush(ctx, eventsKey, "created", "assigned", "inspected").Err(); err != nil {
		return fmt.Errorf("append task events: %w", err)
	}
	events, err := client.LRange(ctx, eventsKey, 0, -1).Result()
	if err != nil {
		return fmt.Errorf("read task events: %w", err)
	}
	eventsType, err := client.Type(ctx, eventsKey).Result()
	if err != nil {
		return fmt.Errorf("read events type: %w", err)
	}
	fmt.Printf("events type=%s values=%v\n", eventsType, events)

	added, err := client.SAdd(ctx, labelsKey, "Go", "backend", "Go").Result()
	if err != nil {
		return fmt.Errorf("add task labels: %w", err)
	}
	labels, err := client.SMembers(ctx, labelsKey).Result()
	if err != nil {
		return fmt.Errorf("read task labels: %w", err)
	}
	labelsType, err := client.Type(ctx, labelsKey).Result()
	if err != nil {
		return fmt.Errorf("read labels type: %w", err)
	}
	fmt.Printf("labels type=%s added=%d values=%v\n", labelsType, added, labels)

	wrongTypeErr := client.HSet(ctx, titleKey, "owner", "learner-a").Err()
	if wrongTypeErr == nil {
		return fmt.Errorf("Redis accepted HSET on a String key")
	}
	if !strings.Contains(wrongTypeErr.Error(), "WRONGTYPE") {
		return fmt.Errorf("HSET on a String key: %w", wrongTypeErr)
	}
	valueAfterConflict, err := client.Get(ctx, titleKey).Result()
	if err != nil {
		return fmt.Errorf("read title after type conflict: %w", err)
	}
	fmt.Printf("type conflict=%v; original title=%q\n", wrongTypeErr, valueAfterConflict)
	return nil
}
