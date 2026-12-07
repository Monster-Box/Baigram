package gateway

import "container/list"

const (
	maxTrackedSentFrames = 4096
	maxTrackedSentBytes  = 64 << 20
)

type sentFrame struct {
	payload []byte
	size    int64
	elem    *list.Element
}

func (c *Conn) trackSentFrame(msgID int64, payload []byte) {
	size := int64(len(payload))
	if size <= 0 || size > maxTrackedSentBytes {
		return
	}
	c.sentMu.Lock()
	defer c.sentMu.Unlock()
	if c.sent == nil {
		c.sent = make(map[int64]*sentFrame)
		c.sentOrder = list.New()
	}
	if old, ok := c.sent[msgID]; ok {
		c.sentOrder.Remove(old.elem)
		c.sentBytes -= old.size
		delete(c.sent, msgID)
	}
	for len(c.sent) >= maxTrackedSentFrames || c.sentBytes+size > maxTrackedSentBytes {
		front := c.sentOrder.Front()
		if front == nil {
			break
		}
		k := front.Value.(int64)
		c.sentOrder.Remove(front)
		if f, ok := c.sent[k]; ok {
			c.sentBytes -= f.size
			delete(c.sent, k)
		}
	}
	f := &sentFrame{payload: payload, size: size}
	f.elem = c.sentOrder.PushBack(msgID)
	c.sent[msgID] = f
	c.sentBytes += size
}

func (c *Conn) ackSentFrames(ids []int64) {
	c.sentMu.Lock()
	defer c.sentMu.Unlock()
	for _, id := range ids {
		if f, ok := c.sent[id]; ok {
			c.sentOrder.Remove(f.elem)
			c.sentBytes -= f.size
			delete(c.sent, id)
		}
	}
}

func (c *Conn) sentFrame(id int64) []byte {
	c.sentMu.Lock()
	defer c.sentMu.Unlock()
	if f, ok := c.sent[id]; ok {
		return f.payload
	}
	return nil
}
