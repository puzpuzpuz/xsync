package xsync_test

import (
	"errors"
	"fmt"
	"regexp"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/puzpuzpuz/xsync/v4"
)

func ExampleNewMap() {
	// A Map must be created with NewMap: the zero value is not usable.
	m := xsync.NewMap[string, int]()
	m.Store("foo", 1)
	v, ok := m.Load("foo")
	fmt.Println(v, ok)

	// Options are passed to NewMap. This map has enough capacity
	// to hold 10,000 entries without growing.
	presized := xsync.NewMap[string, int](xsync.WithPresize(10_000))
	fmt.Println(presized.Size())

	// Output:
	// 1 true
	// 0
}

func ExampleMap_Compute() {
	counts := xsync.NewMap[int, int]()

	// Store a new value.
	v, ok := counts.Compute(42, func(oldValue int, loaded bool) (newValue int, op xsync.ComputeOp) {
		// loaded is false here.
		newValue = 42
		op = xsync.UpdateOp
		return
	})
	// v: 42, ok: true
	fmt.Printf("v: %v, ok: %v\n", v, ok)

	// Update an existing value.
	v, ok = counts.Compute(42, func(oldValue int, loaded bool) (newValue int, op xsync.ComputeOp) {
		// loaded is true here.
		newValue = oldValue + 42
		op = xsync.UpdateOp
		return
	})
	// v: 84, ok: true
	fmt.Printf("v: %v, ok: %v\n", v, ok)

	// Set a new value or keep the old value conditionally.
	var oldVal int
	minVal := 63
	v, ok = counts.Compute(42, func(oldValue int, loaded bool) (newValue int, op xsync.ComputeOp) {
		oldVal = oldValue
		if !loaded || oldValue < minVal {
			newValue = minVal
			op = xsync.UpdateOp
			return
		}
		// Here, the value is already greater than minVal, so instead of
		// updating the map, do nothing.
		op = xsync.CancelOp
		return
	})
	// v: 84, ok: true, oldVal: 84
	fmt.Printf("v: %v, ok: %v, oldVal: %v\n", v, ok, oldVal)

	// Delete an existing value. The deleted value is returned.
	v, ok = counts.Compute(42, func(oldValue int, loaded bool) (newValue int, op xsync.ComputeOp) {
		// loaded is true here.
		op = xsync.DeleteOp
		return
	})
	// v: 84, ok: false
	fmt.Printf("v: %v, ok: %v\n", v, ok)

	// Propagate an error from the compute function to the outer scope.
	var err error
	v, ok = counts.Compute(42, func(oldValue int, loaded bool) (newValue int, op xsync.ComputeOp) {
		if !loaded {
			err = errors.New("something went wrong")
			return 0, xsync.CancelOp // no need to create a key/value pair
		}
		newValue = oldValue + 1
		op = xsync.UpdateOp
		return
	})
	// v: 0, ok: false, err: something went wrong
	fmt.Printf("v: %v, ok: %v, err: %v\n", v, ok, err)

	// Output:
	// v: 42, ok: true
	// v: 84, ok: true
	// v: 84, ok: true, oldVal: 84
	// v: 84, ok: false
	// v: 0, ok: false, err: something went wrong
}

func ExampleMap_LoadOrCompute() {
	cache := xsync.NewMap[string, *regexp.Regexp]()

	// compile returns the compiled pattern from the cache, compiling
	// and storing it first if it's not there yet. If multiple
	// goroutines ask for the same new valid pattern at once, it is
	// compiled only once. An invalid pattern is not stored, so each
	// of the goroutines compiles it and gets the error.
	compile := func(pattern string) (*regexp.Regexp, error) {
		var err error
		re, _ := cache.LoadOrCompute(pattern, func() (newValue *regexp.Regexp, cancel bool) {
			newValue, err = regexp.Compile(pattern)
			// Don't store anything if the pattern is invalid.
			return newValue, err != nil
		})
		return re, err
	}

	re1, err := compile("^a+$")
	fmt.Println(re1.MatchString("aaa"), err)

	re2, _ := compile("^a+$")
	fmt.Println(re1 == re2)

	_, err = compile("a(b")
	fmt.Println(err != nil, cache.Size())

	// Output:
	// true <nil>
	// true
	// true 1
}

func ExampleMap_ComputeRange() {
	m := xsync.NewMap[string, int]()
	m.Store("alice", 10)
	m.Store("bob", 20)
	m.Store("carol", 30)

	m.ComputeRange(func(key string, value int) (newValue int, op xsync.ComputeOp) {
		switch {
		case value > 25:
			return 0, xsync.DeleteOp
		case value == 20:
			return value + 1, xsync.UpdateOp
		default:
			return value, xsync.CancelOp
		}
	})
	fmt.Printf("size: %d\n", m.Size())
	v, _ := m.Load("bob")
	fmt.Printf("bob: %d\n", v)

	// Output:
	// size: 2
	// bob: 21
}

func ExampleMap_DeleteMatching() {
	m := xsync.NewMap[string, int]()
	m.Store("alice", 10)
	m.Store("bob", 20)
	m.Store("carol", 30)
	m.Store("dave", 40)

	// Delete entries with value greater than 25.
	deleted := m.DeleteMatching(func(key string, value int) (delete, stop bool) {
		return value > 25, false
	})
	fmt.Printf("deleted: %d\n", deleted)
	fmt.Printf("size: %d\n", m.Size())

	// Output:
	// deleted: 2
	// size: 2
}

func ExampleMap_Range() {
	m := xsync.NewMap[string, int]()
	m.Store("alice", 10)
	m.Store("bob", 20)
	m.Store("carol", 30)

	// Range iterates over all entries in the map.
	// It acquires bucket locks to ensure each key is visited at most once.
	sum := 0
	m.Range(func(key string, value int) bool {
		sum += value
		return true // continue iteration
	})
	fmt.Printf("sum: %d\n", sum)

	// Output:
	// sum: 60
}

func ExampleMap_All() {
	m := xsync.NewMap[string, int]()
	m.Store("alice", 10)
	m.Store("bob", 20)
	m.Store("carol", 30)

	// All is Range in the form of an iterator.
	sum := 0
	for _, value := range m.All() {
		sum += value
	}
	fmt.Printf("sum: %d\n", sum)

	// Output:
	// sum: 60
}

func ExampleMap_RangeRelaxed() {
	m := xsync.NewMap[string, int]()
	m.Store("alice", 10)
	m.Store("bob", 20)
	m.Store("carol", 30)

	// RangeRelaxed is a faster, lock-free alternative to Range.
	// It does not acquire locks. However, the same key may be
	// visited more than once if it is concurrently deleted and
	// re-inserted during the iteration.
	sum := 0
	m.RangeRelaxed(func(key string, value int) bool {
		sum += value
		return true // continue iteration
	})
	fmt.Printf("sum: %d\n", sum)

	// Output:
	// sum: 60
}

func ExampleCounter() {
	// A Counter must be created with NewCounter: the zero value
	// is not usable.
	c := xsync.NewCounter()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				c.Inc()
			}
		}()
	}
	wg.Wait()

	fmt.Println(c.Value())

	// Output:
	// 8000
}

func ExampleRBMutex() {
	mu := xsync.NewRBMutex()
	config := map[string]string{"mode": "fast"}

	// A reader gets a token from RLock and passes it to RUnlock.
	// The token may be nil, which is fine.
	read := func(key string) string {
		t := mu.RLock()
		defer mu.RUnlock(t)
		return config[key]
	}
	// A writer uses the mutex the same way as sync.RWMutex.
	write := func(key, value string) {
		mu.Lock()
		defer mu.Unlock()
		config[key] = value
	}

	fmt.Println(read("mode"))
	write("mode", "safe")
	fmt.Println(read("mode"))

	// Output:
	// fast
	// safe
}

func ExampleMPMCQueue() {
	const (
		producers        = 4
		consumers        = 2
		itemsPerProducer = 100
	)
	q := xsync.NewMPMCQueue[int](64)

	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 1; i <= itemsPerProducer; i++ {
				// A failed TryEnqueue means that the queue is full or
				// that the call ran into a concurrent operation, so
				// it is retried after a back-off.
				for !q.TryEnqueue(i) {
					runtime.Gosched()
				}
			}
		}()
	}

	var received, sum atomic.Int64
	for c := 0; c < consumers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for received.Load() < producers*itemsPerProducer {
				// Likewise, a failed TryDequeue means that the queue
				// is empty or that the call ran into a concurrent
				// operation.
				item, ok := q.TryDequeue()
				if !ok {
					runtime.Gosched()
					continue
				}
				sum.Add(int64(item))
				received.Add(1)
			}
		}()
	}
	wg.Wait()

	fmt.Println(sum.Load())

	// Output:
	// 20200
}

func ExampleSPSCQueue() {
	q := xsync.NewSPSCQueue[int](16)

	// The only consumer goroutine.
	done := make(chan int)
	go func() {
		sum := 0
		for n := 0; n < 100; {
			item, ok := q.TryDequeue()
			if !ok {
				// The queue is empty. Back off and retry.
				runtime.Gosched()
				continue
			}
			sum += item
			n++
		}
		done <- sum
	}()

	// The only producer goroutine.
	for i := 1; i <= 100; i++ {
		for !q.TryEnqueue(i) {
			// The queue is full. Back off and retry.
			runtime.Gosched()
		}
	}

	fmt.Println(<-done)

	// Output:
	// 5050
}

func ExampleUMPSCQueue() {
	// Dequeue blocks while the queue is empty and can't be interrupted,
	// so the consumer is stopped with a special message.
	type message struct {
		value int
		stop  bool
	}
	q := xsync.NewUMPSCQueue[message]()

	// The only consumer goroutine.
	done := make(chan int)
	go func() {
		sum := 0
		for {
			m := q.Dequeue()
			if m.stop {
				done <- sum
				return
			}
			sum += m.value
		}
	}()

	// Any number of producer goroutines. Enqueue never blocks.
	var wg sync.WaitGroup
	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 1; i <= 100; i++ {
				q.Enqueue(message{value: i})
			}
		}()
	}
	wg.Wait()

	// All producers are done, so this is the last message.
	q.Enqueue(message{stop: true})
	fmt.Println(<-done)

	// Output:
	// 20200
}
