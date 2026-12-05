package main

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	numWorkers = 5
	minDelayMs = 100
	maxDelayMs = 900
)

// Job — задание на обработку одного URL.
type Job struct {
	ID  int
	URL string
}

// Result — результат обработки задания.
type Result struct {
	Job      Job
	Status   string
	Duration time.Duration
}

// processURL — заглушка: имитирует HTTP-запрос случайной задержкой.
func processURL(job Job) Result {
	start := time.Now()
	delay := time.Duration(minDelayMs+rand.Intn(maxDelayMs-minDelayMs)) * time.Millisecond
	time.Sleep(delay)
	return Result{Job: job, Status: "обработан", Duration: time.Since(start)}
}

// worker читает задания из jobs и пишет результаты в results.
func worker(id int, jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()
	for job := range jobs {
		results <- processURL(job)
	}
}

func main() {
	urls := []string{
		"https://example.com",
		"https://api.example.com/users",
		"https://api.example.com/orders",
		"https://static.example.com/assets/app.js",
		"https://static.example.com/assets/styles.css",
		"https://example.com/health",
		"https://example.com/metrics",
		"https://api.example.com/v2/products",
		"https://example.com/slow-endpoint",
		"https://static.example.com/images/logo.png",
	}

	jobsCh := make(chan Job, len(urls))
	resultsCh := make(chan Result, len(urls))

	// Fan-out: запуск пула воркеров
	var wg sync.WaitGroup
	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		go worker(i, jobsCh, resultsCh, &wg)
	}

	// Раздача заданий и сигнал о завершении потока заданий
	for i, u := range urls {
		jobsCh <- Job{ID: i + 1, URL: u}
	}
	close(jobsCh)

	// Fan-in: координатор закрывает канал результатов после завершения воркеров
	go func() {
		wg.Wait()
		close(resultsCh)
	}()

	// Сбор результатов
	var results []Result
	for r := range resultsCh {
		results = append(results, r)
	}

	// Проверка целостности
	processed := make(map[int]bool, len(results))
	for _, r := range results {
		processed[r.Job.ID] = true
	}
	lost := 0
	for i := 1; i <= len(urls); i++ {
		if !processed[i] {
			lost++
			fmt.Printf("ПОТЕРЯНО задание ID=%d (%s)\n", i, urls[i-1])
		}
	}

	// Отчёт
	sort.Slice(results, func(i, j int) bool {
		return results[i].Job.ID < results[j].Job.ID
	})

	var total time.Duration
	var minD, maxD time.Duration = time.Hour, 0

	fmt.Println(strings.Repeat("=", 70))
	fmt.Printf("%-4s %-50s %-12s %s\n", "ID", "URL", "СТАТУС", "ВРЕМЯ")
	fmt.Println(strings.Repeat("=", 70))

	for _, r := range results {
		url := r.Job.URL
		if len(url) > 50 {
			url = url[:47] + "..."
		}
		fmt.Printf("%-4d %-50s %-12s %v\n", r.Job.ID, url, r.Status, r.Duration.Round(time.Millisecond))
		total += r.Duration
		if r.Duration < minD {
			minD = r.Duration
		}
		if r.Duration > maxD {
			maxD = r.Duration
		}
	}

	success := 0
	for _, r := range results {
		if r.Status == "обработан" {
			success++
		}
	}

	fmt.Println(strings.Repeat("=", 70))
	fmt.Printf("Всего URL:          %d\n", len(results))
	fmt.Printf("Успешно обработано: %d\n", success)
	fmt.Printf("Воркеров:           %d\n", numWorkers)
	fmt.Printf("Суммарное время:    %v\n", total.Round(time.Millisecond))
	fmt.Printf("Среднее время:      %v\n", (total / time.Duration(len(results))).Round(time.Millisecond))
	fmt.Printf("Мин / Макс:         %v / %v\n", minD.Round(time.Millisecond), maxD.Round(time.Millisecond))

	if lost == 0 && len(results) == len(urls) {
		fmt.Printf("✓ Целостность подтверждена: обработано %d из %d, потерь нет\n", len(results), len(urls))
	} else {
		fmt.Printf("✗ ОШИБКА: обработано %d, потеряно %d\n", len(results), lost)
	}
}
