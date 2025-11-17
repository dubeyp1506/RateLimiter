package main

import (
	"fmt"
	"time"
)

type RateLimiter struct {
	bucketSize int
	tokens     chan struct{}
	perFill    int
	refillTime time.Duration
	stop       chan struct{}
}

func NewRateLimiter(maxTokens int, refillTime time.Duration, perFill int) *RateLimiter {
	rl := &RateLimiter{
		bucketSize: maxTokens,
		tokens:     make(chan struct{}, maxTokens),
		perFill:    perFill,
		refillTime: refillTime,
		stop:       make(chan struct{}),
	}
	for range maxTokens {
		rl.tokens <- struct{}{}
	}
	go rl.refill()
	return rl
}

func (rl *RateLimiter) refill() {
	ticker := time.NewTicker(rl.refillTime)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			for range rl.perFill {
				select {
				case rl.tokens <- struct{}{}:
				default:
				}
			}
		case <-rl.stop:
			return
		}
	}
}

func (rl *RateLimiter) Stop() {
	close(rl.stop)
}

func (rl *RateLimiter) Allow() bool {
	select {
	case <-rl.tokens:
		return true
	default:
		return false
	}
}

func main() {
	rl := NewRateLimiter(6, time.Second, 2)
	for i := 0; i < 10; i++ {
		if rl.Allow() {
			fmt.Println("Request allowed")
		} else {
			fmt.Println("Request denied")
		}
	}

	time.Sleep(time.Second * 3)

	fmt.Println("+++++After 3 seconds++++")

	for {
		if rl.Allow() {
			fmt.Println("Request allowed")
		} else {
			fmt.Println("Request denied")
			break
		}
	}

	rl.Stop()
}
