package main

import (
	"context"
	"fmt"
	"time"
)


func fetch(ctx context.Context, delay time.Duration) (string, error) {
	timer := time.NewTicker(delay)
	defer timer.Stop()

	select {
	case <-timer.C:
		return "data fetched", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func run(timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	results := make(chan string)
	done := make(chan struct{})

	start := time.Now()


	go func() {
		defer close(done)
		value, err := fetch(ctx, 200*time.Millisecond)
		if err != nil {
			fmt.Println("fetch error:", err)
			return
		}
		select {
		case results <- value:
			fmt.Println("received value:", value)
		case <-ctx.Done():
			fmt.Println("context done:", ctx.Err())
		}
	}()

	select {
	case value := <-results:
		fmt.Println("received value:", value)
	case <-ctx.Done():
		fmt.Println("context done:", ctx.Err())
	}
	<-done

	fmt.Printf("elapsed time: %v\n", time.Since(start))
}

func main() {
	fmt.Println("实验一：150ms 超时")
	run(150 * time.Millisecond)

	fmt.Println("实验二：1s 超时")
	run(time.Second)
}