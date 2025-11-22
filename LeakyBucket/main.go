package main

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	// ErrBucketFull is returned when the bucket has reached capacity
	ErrBucketFull = errors.New("rate limit exceeded: bucket is full")
)

// LeakyBucket implements a rate limiter using the leaky bucket algorithm.
// It processes requests at a constant rate, rejecting excess requests.
type LeakyBucket struct {
	reqQueue    chan int
	timePerLeak time.Duration
	stop        chan struct{}
	wg          sync.WaitGroup
	stopOnce    sync.Once
}

// NewLeakyBucket creates and returns a new LeakyBucket rate limiter.
// maxRequests is the bucket capacity, timePerLeak is the processing interval.
func NewLeakyBucket(maxRequests int, timePerLeak time.Duration) *LeakyBucket {
	lb := &LeakyBucket{
		reqQueue:    make(chan int, maxRequests),
		timePerLeak: timePerLeak,
		stop:        make(chan struct{}),
	}
	return lb
}

// Size returns the current number of requests in the bucket
func (lb *LeakyBucket) Size() int {
	return len(lb.reqQueue)
}

// Capacity returns the maximum capacity of the bucket
func (lb *LeakyBucket) Capacity() int {
	return cap(lb.reqQueue)
}

// Start begins processing requests from the bucket at the configured rate.
func (lb *LeakyBucket) Start() {
	lb.wg.Add(1)
	go lb.leak()
}

func (lb *LeakyBucket) leak() {
	defer lb.wg.Done()
	ticker := time.NewTicker(lb.timePerLeak)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			select {
			case val := <-lb.reqQueue:
				fmt.Println("Request executed", val)
			default:
				// Queue is empty, nothing to leak
			}
		case <-lb.stop:
			return
		}
	}
}

// Allow attempts to add a request to the bucket.
// Returns ErrBucketFull if the bucket is at capacity.
func (lb *LeakyBucket) Allow(val int) error {
	select {
	case lb.reqQueue <- val:
		return nil
	default:
		return ErrBucketFull
	}
}

// Stop the rate limiter and waits for the leak goroutine to finish.
func (lb *LeakyBucket) Stop() {
	lb.stopOnce.Do(func() {
		close(lb.stop)
	})
	lb.wg.Wait()
}

func main() {
	lb := NewLeakyBucket(6, time.Second)
	lb.Start()      // Start the leak process immediately
	defer lb.Stop() // Ensure cleanup

	fmt.Println("=== Leaky Bucket Rate Limiter ===")
	fmt.Println("Capacity: 6 requests")
	fmt.Println("Leak rate: 1 request/second")

	fmt.Println("\n--- Test 1: Fill bucket with 10 requests ---")
	for i := 0; i < 10; i++ {
		err := lb.Allow(i)
		if err != nil {
			fmt.Println(err)
		} else {
			fmt.Println("Request allowed", i)
		}
	}

	time.Sleep(time.Second)

	fmt.Println("Bucket size", lb.Size())

	time.Sleep(time.Second)

	for i := 0; i < 10; i++ {
		err := lb.Allow(i)
		if err != nil {
			fmt.Println(err)
		} else {
			fmt.Println("Request allowed", i)
		}
	}
	time.Sleep(time.Second * 10)
	fmt.Println("\n--- All requests processed ---")
	fmt.Println("Done!")
}
