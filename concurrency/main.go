package main

import (
	"fmt"
	"sync"
)

// This worker function will be a goroutine that processes data from the input channel
func worker(i int, input chan string, output chan string, wg *sync.WaitGroup) {
	defer wg.Done()
	for item := range input {
		fmt.Printf("  worker %d: processing %s\n", i, item)

		result := fmt.Sprintf("prefix-%s", item)

		output <- result
	}

	fmt.Printf("  worker %d: done\n", i)
}

func main() {
	// Concurrent programming requires attention to what blocks, when and where.
	// Must internalize those details first, otherwise code will look wrong
	// or overly complex.
	var wg sync.WaitGroup
	toProcessors := make(chan string)
	fromProcessors := make(chan string)

	// TODO: set this based on the number CPU cores available
	numWorkers := 3

	// Set the WaitGroup count before any goroutines that check it to ensure proper
	// execution order, and ensure race conditions don't cause unexpected results.
	// Possible snafu scenario: If this value is incremented in the same goroutine
	// that calls wg.Done(), and another goroutine uses wg.Wait(), we don't know which
	// will run first.
	// TODO: look up goroutine scheduling order
	wg.Add(numWorkers)
	i := 0
	for i < numWorkers {
		go worker(i, toProcessors, fromProcessors, &wg)
		i = i + 1
	}

	// This goroutine wrap seems unnecessary at first, but recall that unbuffered channels
	// block on write if nothing is available to read. So get this off the main thread so
	// we don't cause a deadlock. The only thing we want on main is waiting for final
	// results on line 67
	go func() {
		j := 0
		for j < 100 {
			toProcessors <- fmt.Sprintf("item:%d", j)
			j = j + 1
		}
		close(toProcessors)
	}()

	// Don't block main thread while waiting for processing goroutines to finish
	go func() {
		wg.Wait()
		close(fromProcessors)
	}()

	// Now we can block main until results are ready. Recall that by default, sends and
	// receives block until the other side is ready.
	for out := range fromProcessors {
		fmt.Printf("main got: %s\n", out)
	}

	fmt.Printf("main is done\n")
}
