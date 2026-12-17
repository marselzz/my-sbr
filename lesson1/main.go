package main

import (
	"sync"
	"time"
	"fmt"
)

type Result struct {
	JobID int
	WorkerID int
	Value int
}

func worker(id int, wg *sync.WaitGroup, jobs <-chan int, results chan<- Result) {
	defer wg.Done()
	for job := range jobs {
		time.Sleep( 50 * time.Millisecond)
		results <- Result{
			JobID: job,
			WorkerID: id,
			Value: job * job,
		}
	}
}
func main() {
	const (
		jobCount = 12
		workerCount = 3
	)

	jobs := make(chan int)
	results := make(chan Result)

	var wg sync.WaitGroup

	start := time.Now()

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go worker(i, &wg, jobs, results)
	}

	go func() {
		for j := 1; j <= jobCount; j++ {
			jobs <- j
		}
		close(jobs)
	}()

	go func() {
		wg.Wait()
		close(results)
	}()

	count, sum := 0, 0
	seen := make(map[int]bool)
	valid := true

	for result := range results {
		fmt.Printf("worker=%d job=%d value=%d\n",
			result.WorkerID, result.JobID, result.Value)

		if seen[result.JobID] ||
			result.Value != result.JobID*result.JobID {
			valid = false
		}
		seen[result.JobID] = true

		count++
		sum += result.Value
	}

	fmt.Printf("完成=%d 总和=%d 正确=%t 耗时=%v\n",
		count, sum,
		valid && count == jobCount && sum == 650,
		time.Since(start))
}