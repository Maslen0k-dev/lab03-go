package solution

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestСкрипкаАртёмСергеевич27(t *testing.T) {
	if got := Answer(); got != 27 {
		t.Fatalf("получено %d, ожидалось 27", got)
	}
}

func TestSemaphore(t *testing.T) {
	sem := NewSemaphore(2)
	var wg sync.WaitGroup
	var active int32
	var maxActive int32

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem.Acquire()

			cur := atomic.AddInt32(&active, 1)
			if cur > atomic.LoadInt32(&maxActive) {
				atomic.StoreInt32(&maxActive, cur)
			}
			time.Sleep(10 * time.Millisecond)
			atomic.AddInt32(&active, -1)

			sem.Release()
		}()
	}
	wg.Wait()
	if maxActive > 2 {
		t.Fatalf("Семафор пропустил больше 2 потоков: %d", maxActive)
	}
}

func TestBarrier(t *testing.T) {
	N := 4
	barrier := NewBarrier(int32(N))
	var wg sync.WaitGroup

	for i := 0; i < N; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(20 * time.Millisecond)
			barrier.ArriveAndWait()
		}()
	}
	wg.Wait()
}

func TestBoundedQueue(t *testing.T) {
	q := NewBoundedQueue(2)
	q.Push(1)
	q.Push(2)

	done := make(chan struct{})
	go func() {
		time.Sleep(10 * time.Millisecond)
		q.Pop()
		close(done)
	}()

	q.Push(3)
	<-done

	item, ok := q.Pop()
	if !ok || item != 2 {
		t.Fatalf("Ожидали 2, получили %v", item)
	}

	item, ok = q.Pop()
	if !ok || item != 3 {
		t.Fatalf("Ожидали 3, получили %v", item)
	}

	q.Close()
	_, ok = q.Pop()
	if ok {
		t.Fatalf("Ожидали false после Close")
	}
}
