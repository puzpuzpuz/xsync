package xsync_test

import (
	"os/exec"
	"regexp"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"unsafe"

	. "github.com/puzpuzpuz/xsync/v4"
)

type atomicInt[T int32 | int64 | uint32 | uint64] interface {
	Load() T
	LoadAcquire() T
	LoadRelaxed() T
	Store(val T)
	StoreRelease(val T)
	StoreRelaxed(val T)
	Swap(new T) T
	CompareAndSwap(old, new T) bool
	Add(delta T) T
}

func testAtomicInt[T int32 | int64 | uint32 | uint64](t *testing.T, x atomicInt[T]) {
	t.Helper()
	check := func(want T) {
		t.Helper()
		if v := x.Load(); v != want {
			t.Fatalf("Load: got %v, want %v", v, want)
		}
		if v := x.LoadAcquire(); v != want {
			t.Fatalf("LoadAcquire: got %v, want %v", v, want)
		}
		if v := x.LoadRelaxed(); v != want {
			t.Fatalf("LoadRelaxed: got %v, want %v", v, want)
		}
	}
	check(0)
	// All bits set, to notice stores that write a part of the value.
	ones := T(0) - 1
	for _, store := range []func(T){x.Store, x.StoreRelease, x.StoreRelaxed} {
		store(ones)
		check(ones)
		store(42)
		check(42)
	}
	if old := x.Swap(43); old != 42 {
		t.Fatalf("Swap: got %v, want 42", old)
	}
	check(43)
	if x.CompareAndSwap(42, 44) {
		t.Fatal("CompareAndSwap succeeded with a wrong old value")
	}
	check(43)
	if !x.CompareAndSwap(43, 44) {
		t.Fatal("CompareAndSwap failed")
	}
	check(44)
	if v := x.Add(6); v != 50 {
		t.Fatalf("Add: got %v, want 50", v)
	}
	check(50)
	if v := x.Add(ones); v != 49 {
		t.Fatalf("Add: got %v, want 49", v)
	}
	check(49)
}

func TestAtomicInt32(t *testing.T) {
	var x Int32
	testAtomicInt(t, &x)
}

func TestAtomicInt64(t *testing.T) {
	var x Int64
	testAtomicInt(t, &x)
}

func TestAtomicUint32(t *testing.T) {
	var x Uint32
	testAtomicInt(t, &x)
}

func TestAtomicUint64(t *testing.T) {
	var x Uint64
	testAtomicInt(t, &x)
}

func TestAtomicPointer(t *testing.T) {
	var x Pointer[int]
	check := func(want *int) {
		t.Helper()
		if v := x.Load(); v != want {
			t.Fatalf("Load: got %p, want %p", v, want)
		}
		if v := x.LoadAcquire(); v != want {
			t.Fatalf("LoadAcquire: got %p, want %p", v, want)
		}
		if v := x.LoadRelaxed(); v != want {
			t.Fatalf("LoadRelaxed: got %p, want %p", v, want)
		}
	}
	check(nil)
	a, b := new(int), new(int)
	for _, store := range []func(*int){x.Store, x.StoreRelease, x.StoreRelaxed} {
		store(a)
		check(a)
		store(nil)
		check(nil)
	}
	if old := x.Swap(a); old != nil {
		t.Fatalf("Swap: got %p, want nil", old)
	}
	check(a)
	if x.CompareAndSwap(b, nil) {
		t.Fatal("CompareAndSwap succeeded with a wrong old value")
	}
	check(a)
	if !x.CompareAndSwap(a, b) {
		t.Fatal("CompareAndSwap failed")
	}
	check(b)
}

func TestAtomicLayout(t *testing.T) {
	if s := unsafe.Sizeof(Int32{}); s != 4 {
		t.Fatalf("unexpected Int32 size: %d", s)
	}
	if s := unsafe.Sizeof(Uint32{}); s != 4 {
		t.Fatalf("unexpected Uint32 size: %d", s)
	}
	if s := unsafe.Sizeof(Int64{}); s != 8 {
		t.Fatalf("unexpected Int64 size: %d", s)
	}
	if s := unsafe.Sizeof(Uint64{}); s != 8 {
		t.Fatalf("unexpected Uint64 size: %d", s)
	}
	if s := unsafe.Sizeof(Pointer[int]{}); s != unsafe.Sizeof(uintptr(0)) {
		t.Fatalf("unexpected Pointer size: %d", s)
	}

	// 64-bit atomics must be 8 byte aligned on 32-bit archs too.
	type misaligned struct {
		_ int32
		i Int64
		_ int32
		u Uint64
	}
	s := new(misaligned)
	if a := uintptr(unsafe.Pointer(&s.i)); a%8 != 0 {
		t.Fatalf("Int64 is not aligned: %x", a)
	}
	if a := uintptr(unsafe.Pointer(&s.u)); a%8 != 0 {
		t.Fatalf("Uint64 is not aligned: %x", a)
	}
	s.i.Add(1)
	s.u.Add(1)
}

// Checks that the data written before StoreRelease is visible after
// LoadAcquire. The message is adjacent to the flag, but belongs to the
// previous cache line.
func TestAtomicReleaseAcquire(t *testing.T) {
	iters := uint32(1_000_000)
	if testing.Short() {
		iters = 100_000
	}
	type message struct {
		_    [60]byte
		data uint32
		flag Uint32
		_    [60]byte
		ack  Uint32
	}
	m := new(message)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := uint32(1); i <= iters; i++ {
			m.data = i
			m.flag.StoreRelease(i)
			for m.ack.LoadAcquire() != i {
				runtime.Gosched()
			}
		}
	}()
	for i := uint32(1); i <= iters; i++ {
		for m.flag.LoadAcquire() != i {
			runtime.Gosched()
		}
		if data := m.data; data != i && !t.Failed() {
			t.Errorf("got stale data: %d, want %d", data, i)
		}
		m.ack.StoreRelease(i)
	}
	<-done
}

// Checks that the objects published with StoreRelease are visible to
// the GC and to the readers.
func TestAtomicPointer_PublishWithGC(t *testing.T) {
	iters := 300_000
	if testing.Short() {
		iters = 30_000
	}
	type object struct {
		a, b int
		next *object
	}
	var (
		p    Pointer[object]
		stop atomic.Bool
	)
	gcDone := make(chan struct{})
	go func() {
		defer close(gcDone)
		for !stop.Load() {
			runtime.GC()
		}
	}()
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for i := 1; i <= iters; i++ {
			p.StoreRelease(&object{a: i, b: -i, next: &object{a: i}})
		}
	}()
	for last := 0; last != iters; {
		o := p.LoadAcquire()
		if o == nil {
			runtime.Gosched()
			continue
		}
		if o.a < last || o.b != -o.a || o.next.a != o.a {
			t.Errorf("got unexpected object: %+v, last: %d", o, last)
			break
		}
		last = o.a
	}
	<-writerDone
	stop.Store(true)
	<-gcDone
}

// StoreRelease relies on the compiler to keep the store as is and in its
// place, so check the generated code.
func TestAtomicReleaseCodegen(t *testing.T) {
	if runtime.GOARCH != "amd64" || runtime.Compiler != "gc" {
		t.Skip("release stores use sync/atomic")
	}
	goCmd, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go command is not available")
	}
	out, err := exec.Command(goCmd, "build", "-gcflags=-S", "./testdata/atomics").CombinedOutput()
	if err != nil {
		t.Fatalf("go build failed: %v\n%s", err, out)
	}
	funcs := make(map[string]string)
	var name string
	for _, line := range strings.Split(string(out), "\n") {
		if !strings.HasPrefix(line, "\t") {
			name = ""
			if sym, _, ok := strings.Cut(line, " STEXT "); ok {
				name = sym[strings.LastIndex(sym, ".")+1:]
			}
			continue
		}
		// Lines look like "\t0x0000 00000 (file.go:42)\tMOVL\t$1, 60(AX)".
		if _, instr, ok := strings.Cut(line, ")\t"); ok && name != "" {
			funcs[name] += instr + "\n"
		}
	}

	const barrier = `MOVL\s\S*compilerBarrier\S*\(SB\), \w+\n(.*\n)*?`
	for _, tc := range []struct {
		fn   string
		want string
	}{
		// Must not be merged into a single store.
		{"Publish", `MOVL\s\$1, 60\(\w+\)\n(.*\n)*?` + barrier + `MOVL\s\$1, 64\(\w+\)\n`},
		{"StoreTwice", barrier + `MOVQ\s\$1, \(\w+\)\n(.*\n)*?` + barrier + `MOVQ\s\$2, \(\w+\)\n`},
		// Must have a GC write barrier.
		{"StorePointer", barrier + `.*runtime\.writeBarrier\(SB\)(.*\n)*?MOVQ\s\w+, \(\w+\)\n`},
		// Must load the value in the loop.
		{"WaitForChange", `MOVL\s\(\w+\), \w+\n(.*\n)*?.*\s\(\w+\), \w+\n`},
	} {
		code, ok := funcs[tc.fn]
		if !ok {
			t.Fatalf("%s not found in the compiler output:\n%s", tc.fn, out)
		}
		if !regexp.MustCompile(tc.want).MatchString(code) {
			t.Errorf("unexpected code generated for %s:\n%s", tc.fn, code)
		}
		// XCHGL AX, AX is a NOP.
		if regexp.MustCompile(`XCHG[LQ]\s.*\(`).MatchString(code) {
			t.Errorf("got XCHG in %s:\n%s", tc.fn, code)
		}
	}
}

func BenchmarkAtomicUint64_Store(b *testing.B) {
	var x Uint64
	for i := 0; i < b.N; i++ {
		x.Store(uint64(i))
	}
}

func BenchmarkAtomicUint64_StoreRelease(b *testing.B) {
	var x Uint64
	for i := 0; i < b.N; i++ {
		x.StoreRelease(uint64(i))
	}
}

func BenchmarkAtomicPointer_Store(b *testing.B) {
	var x Pointer[int]
	v := new(int)
	for i := 0; i < b.N; i++ {
		x.Store(v)
	}
}

func BenchmarkAtomicPointer_StoreRelease(b *testing.B) {
	var x Pointer[int]
	v := new(int)
	for i := 0; i < b.N; i++ {
		x.StoreRelease(v)
	}
}
