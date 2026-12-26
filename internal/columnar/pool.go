package columnar

import "context"

// BoundedPool pre-allocates a fixed number of reusable columnar batches.
// When all batches are in flight, Acquire blocks until a downstream writer
// releases one, enforcing a hard memory cap and end-to-end backpressure.
type BoundedPool struct {
	ch        chan *Batch
	batchSize int
}

func NewBoundedPool(schema *Schema, poolSlots int, batchSize int) *BoundedPool {
	if poolSlots < 2 {
		poolSlots = 2
	}
	if batchSize < 1 {
		batchSize = 4096
	}
	ch := make(chan *Batch, poolSlots)
	for range poolSlots {
		ch <- NewBatch(schema, batchSize)
	}
	return &BoundedPool{
		ch:        ch,
		batchSize: batchSize,
	}
}

func (p *BoundedPool) BatchSize() int {
	return p.batchSize
}

func (p *BoundedPool) Acquire(ctx context.Context) (*Batch, error) {
	select {
	case b := <-p.ch:
		b.Reset()
		return b, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p *BoundedPool) Release(b *Batch) {
	if b == nil {
		return
	}
	b.Reset()
	p.ch <- b
}
