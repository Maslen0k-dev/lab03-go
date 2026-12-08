package solution

import (
	"sync"
	"sync/atomic"
)

func Answer() uint64 {
	return 27
}

type CondVar struct {
	lock    sync.Mutex
	waiters []chan struct{}
}

func (cv *CondVar) Wait(mu sync.Locker) {
	cv.lock.Lock()
	ch := make(chan struct{})
	cv.waiters = append(cv.waiters, ch)
	cv.lock.Unlock()

	mu.Unlock()
	<-ch
	mu.Lock()
}

func (cv *CondVar) NotifyOne() {
	cv.lock.Lock()
	if len(cv.waiters) > 0 {
		close(cv.waiters[0])
		cv.waiters = cv.waiters[1:]
	}
	cv.lock.Unlock()
}

func (cv *CondVar) NotifyAll() {
	cv.lock.Lock()
	for _, ch := range cv.waiters {
		close(ch)
	}
	cv.waiters = nil
	cv.lock.Unlock()
}

type Semaphore struct {
	count int32
	mu    sync.Mutex
	cond  CondVar
}

func NewSemaphore(n int32) *Semaphore {
	return &Semaphore{count: n}
}

func (s *Semaphore) Acquire() {
	s.mu.Lock()
	for atomic.LoadInt32(&s.count) <= 0 {
		s.cond.Wait(&s.mu)
	}
	atomic.AddInt32(&s.count, -1)
	s.mu.Unlock()
}

func (s *Semaphore) Release() {
	s.mu.Lock()
	atomic.AddInt32(&s.count, 1)
	s.cond.NotifyOne()
	s.mu.Unlock()
}

type Barrier struct {
	n          int32
	arrived    int32
	generation int32
	mu         sync.Mutex
	cond       CondVar
}

func NewBarrier(n int32) *Barrier {
	return &Barrier{n: n}
}

func (b *Barrier) ArriveAndWait() bool {
	b.mu.Lock()
	gen := b.generation
	b.arrived++
	if b.arrived == b.n {
		b.arrived = 0
		b.generation++
		b.cond.NotifyAll()
		b.mu.Unlock()
		return true
	}
	for gen == b.generation {
		b.cond.Wait(&b.mu)
	}
	b.mu.Unlock()
	return false
}

type Latch struct {
	count int32
	mu    sync.Mutex
	cond  CondVar
}

func NewLatch(n int32) *Latch {
	return &Latch{count: n}
}

func (l *Latch) CountDown() {
	l.mu.Lock()
	atomic.AddInt32(&l.count, -1)
	if atomic.LoadInt32(&l.count) == 0 {
		l.cond.NotifyAll()
	}
	l.mu.Unlock()
}

func (l *Latch) Wait() {
	l.mu.Lock()
	for atomic.LoadInt32(&l.count) > 0 {
		l.cond.Wait(&l.mu)
	}
	l.mu.Unlock()
}

type BoundedQueue struct {
	items    []interface{}
	capacity int
	mu       sync.Mutex
	notFull  CondVar
	notEmpty CondVar
	closed   bool
}

func NewBoundedQueue(capacity int) *BoundedQueue {
	return &BoundedQueue{
		capacity: capacity,
		items:    make([]interface{}, 0, capacity),
	}
}

func (q *BoundedQueue) Push(item interface{}) {
	q.mu.Lock()
	for len(q.items) == q.capacity && !q.closed {
		q.notFull.Wait(&q.mu)
	}
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.items = append(q.items, item)
	q.notEmpty.NotifyOne()
	q.mu.Unlock()
}

func (q *BoundedQueue) Pop() (interface{}, bool) {
	q.mu.Lock()
	for len(q.items) == 0 && !q.closed {
		q.notEmpty.Wait(&q.mu)
	}
	if len(q.items) == 0 && q.closed {
		q.mu.Unlock()
		return nil, false
	}
	item := q.items[0]
	q.items = q.items[1:]
	q.notFull.NotifyOne()
	q.mu.Unlock()
	return item, true
}

func (q *BoundedQueue) Close() {
	q.mu.Lock()
	q.closed = true
	q.notEmpty.NotifyAll()
	q.notFull.NotifyAll()
	q.mu.Unlock()
}

func (q *BoundedQueue) Storm() {
	q.mu.Lock()
	q.notEmpty.NotifyAll()
	q.notFull.NotifyAll()
	q.mu.Unlock()
}
