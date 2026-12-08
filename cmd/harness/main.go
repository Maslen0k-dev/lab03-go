package main

import (
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"pp/lab/solution"
)

func usage() {
	fmt.Fprint(os.Stderr, `Использование: harness <команда> [аргументы]

Работа №3 должна поддерживать команды:
  info
  semaphore <T> <permits> <N>
  queue <P> <C> <items> <capacity>
  barrier <T> <rounds>
  latch <T>
  notify-storm <C> <items>
  stress <T> <N>
  bench-queue <P> <C> <items> <capacity>
`)
}

func arg(rest []string, index int, fallback uint64) uint64 {
	if index >= len(rest) {
		return fallback
	}
	val, err := strconv.ParseUint(rest[index], 10, 64)
	if err != nil {
		return fallback
	}
	return val
}

func run(args []string) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("не указана команда")
	}
	command, rest := args[0], args[1:]

	switch command {
	case "info":
		fmt.Println(`{"lab":3,"language":"Go"}`)

	case "answer":
		fmt.Printf(`{"answer":%d}`+"\n", solution.Answer())

	case "semaphore":
		t := arg(rest, 0, 10)
		permits := arg(rest, 1, 2)
		n := arg(rest, 2, 100)

		sem := solution.NewSemaphore(int32(permits))
		var wg sync.WaitGroup
		var maxActive int32
		var active int32

		start := time.Now()
		for i := uint64(0); i < t; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := uint64(0); j < n; j++ {
					sem.Acquire()

					cur := atomic.AddInt32(&active, 1)
					if cur > atomic.LoadInt32(&maxActive) {
						atomic.StoreInt32(&maxActive, cur)
					}
					time.Sleep(1 * time.Millisecond)
					atomic.AddInt32(&active, -1)

					sem.Release()
				}
			}()
		}
		wg.Wait()
		fmt.Printf(`{"threads":%d,"permits":%d,"iterations":%d,"max_active":%d,"time_ms":%d}`+"\n",
			t, permits, n, maxActive, time.Since(start).Milliseconds())

	case "queue":
		p := arg(rest, 0, 2)
		c := arg(rest, 1, 2)
		items := arg(rest, 2, 100)
		capacity := arg(rest, 3, 10)

		q := solution.NewBoundedQueue(int(capacity))
		var wg sync.WaitGroup
		var consumed int32

		start := time.Now()
		for i := uint64(0); i < p; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := uint64(0); j < items; j++ {
					q.Push(j)
				}
			}()
		}

		for i := uint64(0); i < c; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := uint64(0); j < items; j++ {
					q.Pop()
					atomic.AddInt32(&consumed, 1)
				}
			}()
		}
		wg.Wait()
		q.Close()

		fmt.Printf(`{"producers":%d,"consumers":%d,"items":%d,"capacity":%d,"consumed":%d,"time_ms":%d}`+"\n",
			p, c, items, capacity, consumed, time.Since(start).Milliseconds())

	case "barrier":
		t := arg(rest, 0, 4)
		rounds := arg(rest, 1, 10)

		bar := solution.NewBarrier(int32(t))
		var wg sync.WaitGroup
		start := time.Now()

		for i := uint64(0); i < t; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for r := uint64(0); r < rounds; r++ {
					bar.ArriveAndWait()
				}
			}()
		}
		wg.Wait()
		fmt.Printf(`{"threads":%d,"rounds":%d,"time_ms":%d}`+"\n",
			t, rounds, time.Since(start).Milliseconds())

	case "latch":
		t := arg(rest, 0, 4)

		latch := solution.NewLatch(int32(t))
		var wg sync.WaitGroup
		start := time.Now()

		for i := uint64(0); i < t; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				time.Sleep(10 * time.Millisecond)
				latch.CountDown()
			}()
		}
		latch.Wait()
		wg.Wait()
		fmt.Printf(`{"threads":%d,"time_ms":%d}`+"\n", t, time.Since(start).Milliseconds())

	case "notify-storm":
		c := arg(rest, 0, 4)
		items := arg(rest, 1, 100)

		q := solution.NewBoundedQueue(10)
		var wg sync.WaitGroup
		var consumed int32

		stopStorm := make(chan struct{})
		go func() {
			for {
				select {
				case <-stopStorm:
					return
				default:
					q.Storm()
				}
			}
		}()

		start := time.Now()
		wg.Add(1)
		go func() {
			defer wg.Done()
			// ИСПРАВЛЕНО: Производитель кладет c*items элементов, чтобы всем хватило
			for j := uint64(0); j < c*items; j++ {
				q.Push(j)
			}
		}()

		for i := uint64(0); i < c; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := uint64(0); j < items; j++ {
					q.Pop()
					atomic.AddInt32(&consumed, 1)
				}
			}()
		}

		wg.Wait()
		close(stopStorm)
		q.Close()

		fmt.Printf(`{"consumers":%d,"items":%d,"consumed":%d,"time_ms":%d}`+"\n",
			c, items, consumed, time.Since(start).Milliseconds())

	case "stress":
		t := arg(rest, 0, 16)
		n := arg(rest, 1, 1000)

		q := solution.NewBoundedQueue(10)
		var wg sync.WaitGroup
		start := time.Now()

		// ИСПРАВЛЕНО: Разделили на производителей и потребителей, чтобы не было вечного ожидания
		for i := uint64(0); i < t; i++ {
			wg.Add(1)
			go func(id uint64) {
				defer wg.Done()
				for j := uint64(0); j < n; j++ {
					q.Push(j)
				}
			}(i)
		}

		var cwg sync.WaitGroup
		for i := uint64(0); i < t; i++ {
			cwg.Add(1)
			go func(id uint64) {
				defer cwg.Done()
				for j := uint64(0); j < n; j++ {
					q.Pop()
				}
			}(i)
		}

		wg.Wait()
		q.Close()
		cwg.Wait()

		fmt.Printf(`{"threads":%d,"iterations":%d,"time_ms":%d}`+"\n",
			t, n, time.Since(start).Milliseconds())

	case "bench-queue":
		p := arg(rest, 0, 2)
		c := arg(rest, 1, 2)
		items := arg(rest, 2, 1000)
		capacity := arg(rest, 3, 10)

		q := solution.NewBoundedQueue(int(capacity))
		var wg sync.WaitGroup

		start := time.Now()
		for i := uint64(0); i < p; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := uint64(0); j < items; j++ {
					q.Push(j)
				}
			}()
		}
		for i := uint64(0); i < c; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := uint64(0); j < items; j++ {
					q.Pop()
				}
			}()
		}
		wg.Wait()
		q.Close()

		duration := time.Since(start)
		nsPerOp := duration.Nanoseconds() / int64(p*items)

		fmt.Printf(`{"producers":%d,"consumers":%d,"items":%d,"capacity":%d,"ns_per_op":%d}`+"\n",
			p, c, items, capacity, nsPerOp)

	default:
		usage()
		return fmt.Errorf("неизвестная команда: %s", command)
	}
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "ошибка: %v\n", err)
		os.Exit(2)
	}
}
