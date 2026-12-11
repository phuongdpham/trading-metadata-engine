package conflation

import (
	"sync"
	"sync/atomic"
)

// Quote is a flat value struct overwritten in place inside each client's conflation table.
type Quote struct {
	SymbolID       uint32
	BookSeqNum     uint64
	BestBidTicks   int64
	BestBidQty     int64
	BestAskTicks   int64
	BestAskQty     int64
	LastTradeTicks int64
	PublishTsNs    int64
}

// ClientSession maintains a fixed O(symbols) latest-value slot table plus a size-1 wakeup signal.
type ClientSession struct {
	id         string
	maxSymbols uint32

	mu       sync.Mutex
	slots    []Quote
	dirty    []bool
	dirtyIDs []uint32
	notify   chan struct{}

	published atomic.Int64
	conflated atomic.Int64
	delivered atomic.Int64
}

func newClientSession(id string, maxSymbols uint32) *ClientSession {
	return &ClientSession{
		id:         id,
		maxSymbols: maxSymbols,
		slots:      make([]Quote, maxSymbols),
		dirty:      make([]bool, maxSymbols),
		dirtyIDs:   make([]uint32, 0, maxSymbols),
		notify:     make(chan struct{}, 1),
	}
}

// Update overwrites the symbol's latest quote in place and wakes the client non-blockingly.
func (c *ClientSession) Update(q Quote) {
	if q.SymbolID >= c.maxSymbols {
		return
	}
	c.mu.Lock()
	c.slots[q.SymbolID] = q
	if c.dirty[q.SymbolID] {
		c.conflated.Add(1)
	} else {
		c.dirty[q.SymbolID] = true
		c.dirtyIDs = append(c.dirtyIDs, q.SymbolID)
	}
	c.mu.Unlock()
	c.published.Add(1)

	// Size-1 non-blocking wakeup signal: producer never blocks on slow clients.
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

// Notify returns the size-1 wakeup channel signaled whenever one or more quotes are ready.
func (c *ClientSession) Notify() <-chan struct{} {
	return c.notify
}

// Drain copies all updated latest quotes into dst without allocating and resets dirty flags.
func (c *ClientSession) Drain(dst []Quote) []Quote {
	c.mu.Lock()
	for _, sym := range c.dirtyIDs {
		dst = append(dst, c.slots[sym])
		c.dirty[sym] = false
	}
	c.dirtyIDs = c.dirtyIDs[:0]
	c.mu.Unlock()
	c.delivered.Add(int64(len(dst)))
	return dst
}

func (c *ClientSession) ID() string              { return c.id }
func (c *ClientSession) PublishedCount() int64   { return c.published.Load() }
func (c *ClientSession) ConflatedCount() int64   { return c.conflated.Load() }
func (c *ClientSession) DeliveredCount() int64   { return c.delivered.Load() }

// ConflatedTickerPlant fans out latest-value quotes to subscribed clients with bounded O(clients * symbols) heap.
type ConflatedTickerPlant struct {
	maxSymbols uint32

	mu      sync.RWMutex
	clients []*ClientSession
}

func NewConflatedTickerPlant(maxSymbols uint32) *ConflatedTickerPlant {
	if maxSymbols == 0 {
		maxSymbols = 64
	}
	return &ConflatedTickerPlant{
		maxSymbols: maxSymbols,
		clients:    make([]*ClientSession, 0, 16),
	}
}

func (p *ConflatedTickerPlant) RegisterClient(id string) *ClientSession {
	c := newClientSession(id, p.maxSymbols)
	p.mu.Lock()
	p.clients = append(p.clients, c)
	p.mu.Unlock()
	return c
}

func (p *ConflatedTickerPlant) UnregisterClient(id string) {
	p.mu.Lock()
	for i, c := range p.clients {
		if c.id == id {
			p.clients[i] = p.clients[len(p.clients)-1]
			p.clients[len(p.clients)-1] = nil
			p.clients = p.clients[:len(p.clients)-1]
			break
		}
	}
	p.mu.Unlock()
}

// Publish broadcasts q to all registered clients in place without blocking or queuing.
func (p *ConflatedTickerPlant) Publish(q Quote) {
	p.mu.RLock()
	for _, c := range p.clients {
		c.Update(q)
	}
	p.mu.RUnlock()
}
