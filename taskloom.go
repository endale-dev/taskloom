package taskloom

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrQueueFull      = errors.New("taskloom: queue full")
	ErrClosed         = errors.New("taskloom: processor closed")
	ErrNotStarted     = errors.New("taskloom: processor not started")
	ErrAlreadyStarted = errors.New("taskloom: already started")
	ErrNilJob         = errors.New("taskloom: nil job")
	ErrInvalidConfig  = errors.New("taskloom: negative job timeout")
)

const defaultCapacity = 64

type Job interface {
	Run(ctx context.Context) error
}

type Func func(ctx context.Context) error

func (f Func) Run(ctx context.Context) error { return f(ctx) }

type ErrorHandler func(error)

type Config struct {
	Workers      int
	Capacity     int
	JobTimeout   time.Duration
	ErrorHandler ErrorHandler
}

type Stats struct {
	Submitted uint64
	Completed uint64
	Failed    uint64
	Dropped   uint64
	InFlight  int
	Queued    int
}

type Processor struct {
	workers    int
	jobTimeout time.Duration
	onError    ErrorHandler

	queue   chan Job
	closing chan struct{}

	mu           sync.Mutex
	started      bool
	closed       bool
	dropping     bool
	pending      int
	idle         chan struct{}
	shutdownDone chan struct{}
	shutdownErr  error

	runCtx    context.Context
	runCancel context.CancelFunc

	workerWG sync.WaitGroup
	submitWG sync.WaitGroup

	submitted atomic.Uint64
	completed atomic.Uint64
	failed    atomic.Uint64
	dropped   atomic.Uint64
	inFlight  atomic.Int64
}

func New(cfg Config) (*Processor, error) {
	if cfg.JobTimeout < 0 {
		return nil, ErrInvalidConfig
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.NumCPU()
	}
	capacity := cfg.Capacity
	if capacity <= 0 {
		capacity = defaultCapacity
	}
	idle := make(chan struct{})
	close(idle)
	return &Processor{
		workers:      workers,
		jobTimeout:   cfg.JobTimeout,
		onError:      cfg.ErrorHandler,
		queue:        make(chan Job, capacity),
		closing:      make(chan struct{}),
		idle:         idle,
		shutdownDone: make(chan struct{}),
	}, nil
}

func (p *Processor) Start() error {
	return p.StartContext(context.Background())
}

func (p *Processor) StartContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return ErrAlreadyStarted
	}
	p.runCtx, p.runCancel = context.WithCancel(ctx)
	p.started = true
	for i := 0; i < p.workers; i++ {
		p.workerWG.Add(1)
		go p.worker()
	}
	return nil
}

func (p *Processor) Submit(job Job) error {
	if nilJob(job) {
		return ErrNilJob
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.started {
		return ErrNotStarted
	}
	if p.closed {
		return ErrClosed
	}
	select {
	case p.queue <- job:
		p.addPending()
		p.submitted.Add(1)
		return nil
	default:
		return ErrQueueFull
	}
}

func (p *Processor) SubmitWait(ctx context.Context, job Job) error {
	if nilJob(job) {
		return ErrNilJob
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	if !p.started {
		p.mu.Unlock()
		return ErrNotStarted
	}
	if p.closed {
		p.mu.Unlock()
		return ErrClosed
	}
	p.addPending()
	p.submitWG.Add(1)
	p.mu.Unlock()
	defer p.submitWG.Done()
	select {
	case p.queue <- job:
		p.submitted.Add(1)
		return nil
	case <-ctx.Done():
		p.finishPending()
		return ctx.Err()
	case <-p.closing:
		p.finishPending()
		return ErrClosed
	}
}

func (p *Processor) Go(fn func(context.Context) error) error {
	if fn == nil {
		return ErrNilJob
	}
	return p.Submit(Func(fn))
}

func (p *Processor) GoWait(ctx context.Context, fn func(context.Context) error) error {
	if fn == nil {
		return ErrNilJob
	}
	return p.SubmitWait(ctx, Func(fn))
}

func (p *Processor) Wait(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	if !p.started {
		p.mu.Unlock()
		return ErrNotStarted
	}
	idle := p.idle
	p.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Processor) Stats() Stats {
	return Stats{
		Submitted: p.submitted.Load(),
		Completed: p.completed.Load(),
		Failed:    p.failed.Load(),
		Dropped:   p.dropped.Load(),
		InFlight:  int(p.inFlight.Load()),
		Queued:    len(p.queue),
	}
}

func (p *Processor) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	if !p.started {
		p.mu.Unlock()
		return ErrNotStarted
	}
	if p.closed {
		done := p.shutdownDone
		p.mu.Unlock()
		<-done
		return p.shutdownErr
	}
	p.closed = true
	close(p.closing)
	p.mu.Unlock()

	p.submitWG.Wait()
	close(p.queue)
	p.mu.Lock()
	idle := p.idle
	p.mu.Unlock()

	var err error
	select {
	case <-idle:
	case <-ctx.Done():
		err = ctx.Err()
		p.mu.Lock()
		p.dropping = true
		p.mu.Unlock()
		p.runCancel()
		<-idle
	}
	p.workerWG.Wait()
	p.runCancel()
	p.shutdownErr = err
	close(p.shutdownDone)
	return err
}

func (p *Processor) Close() error {
	p.mu.Lock()
	started := p.started
	p.mu.Unlock()
	if !started {
		return nil
	}
	return p.Shutdown(context.Background())
}

func (p *Processor) addPending() {
	if p.pending == 0 {
		p.idle = make(chan struct{})
	}
	p.pending++
}

func nilJob(job Job) bool {
	if job == nil {
		return true
	}
	fn, ok := job.(Func)
	return ok && fn == nil
}

func (p *Processor) finishPending() {
	p.mu.Lock()
	p.pending--
	if p.pending == 0 {
		close(p.idle)
	}
	p.mu.Unlock()
}

func (p *Processor) reportError(err error) {
	if p.onError == nil || err == nil {
		return
	}
	defer func() { _ = recover() }()
	p.onError(err)
}
