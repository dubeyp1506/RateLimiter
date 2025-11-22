# RateLimiter (Go)

A small **practice** project implementing basic rate-limiting algorithms in Go.  
Designed to be minimal and readable — great for experimenting with Token Bucket, Leaky Bucket, and Fixed Window strategies.

---

## Features

- ✅ Token Bucket  
- ✅ Leaky Bucket  
- ✅ Fixed Window  
- Simple API: `Allow()` / `TryConsume()`  
- In-memory, easy to read and adapt

---

## Quick example

```go
package main

import (
	"fmt"
	"time"
)

// Example usage (assumes NewTokenBucket is implemented in the repo)
func main() {
	// 5 tokens per second, burst capacity 10
	limiter := NewTokenBucket(5, 10)

	for i := 1; i <= 12; i++ {
		if limiter.Allow() {
			fmt.Printf("%02d: allowed\n", i)
		} else {
			fmt.Printf("%02d: rate limited\n", i)
		}
		time.Sleep(100 * time.Millisecond) // simulate requests
	}
}
