package cdn

import (
	"container/list"
	"hash/fnv"
	"sync"
	"time"
)

// Object is immutable on the wire. Callers must not mutate its byte slice.
type Object struct {
	Body []byte
	Tags []string
	Expires time.Time
}
type entry struct { key string; object Object }

type Cache struct {
	mu sync.Mutex
	capacity, windowCap int
	policy string
	window, main *list.List
	windowMap, mainMap map[string]*list.Element
	sketch [4][512]uint8
	samples int
}

func NewCache(capacity int, policy string) *Cache {
	if capacity < 2 { capacity = 2 }
	window := capacity / 10; if window < 1 { window = 1 }
	if policy == "lru" { window = capacity }
	return &Cache{capacity: capacity,windowCap:window,policy:policy,window:list.New(), main:list.New(),windowMap:map[string]*list.Element{}, mainMap:map[string]*list.Element{}}
}
func hash(key string, salt uint32) uint32 { h:=fnv.New32a(); h.Write([]byte{byte(salt)}); h.Write([]byte(key)); return h.Sum32() }
func (c *Cache) observe(key string) {
	c.samples++
	for i:=0;i<4;i++ { j:=hash(key,uint32(i))%512; if c.sketch[i][j]<15 { c.sketch[i][j]++ } }
	if c.samples >= 8192 {
		for i:= range c.sketch { for j:=range c.sketch[i] { c.sketch[i][j] >>= 1 } }; c.samples=4096
	}
}
func (c *Cache) freq(key string) uint8 {
	n:=uint8(15);for i:=0;i<4;i++ { x:=c.sketch[i][hash(key,uint32(i))%512]; if x<n {n=x} }; return n
}
func drop(l *list.List, m map[string]*list.Element, e *list.Element) {
	delete(m,e.Value.(entry).key); l.Remove(e)
}
func (c *Cache) Get(key string) (Object,bool) {
	c.mu.Lock();defer c.mu.Unlock()
	c.observe(key)
	for _,x:=range []struct{l *list.List;m map[string]*list.Element}{{c.window,c.windowMap},{c.main,c.mainMap}} {
		if e:=x.m[key];e!=nil {
			v:=e.Value.(entry).object
			if !v.Expires.IsZero() && time.Now().After(v.Expires) {drop(x.l,x.m,e);return Object{},false}
			x.l.MoveToFront(e);return v,true
		}
	}
	return Object{},false
}
func (c *Cache) Put(key string, o Object) {
	c.mu.Lock(); defer c.mu.Unlock()
	if e:=c.windowMap[key];e!=nil{e.Value=entry{key,o};c.window.MoveToFront(e);return}
	if e:=c.mainMap[key];e!=nil{e.Value=entry{key,o};c.main.MoveToFront(e);return}
	c.windowMap[key]=c.window.PushFront(entry{key,o})
	if c.window.Len()<=c.windowCap{return}
	candidate:=c.window.Back();v:=candidate.Value.(entry);drop(c.window,c.windowMap,candidate)
	if c.policy=="lru"{return}
	mainCap:=c.capacity-c.windowCap
	if c.main.Len()>=mainCap {
		victim:=c.main.Back()
		if c.freq(v.key)<c.freq(victim.Value.(entry).key){return}
		drop(c.main,c.mainMap,victim)
	}
	c.mainMap[v.key]=c.main.PushFront(v)
}
func (c *Cache) Purge(tag string) int {
	c.mu.Lock(); defer c.mu.Unlock(); total:=0
	for _,x:=range []struct{l *list.List;m map[string]*list.Element}{{c.window,c.windowMap},{c.main,c.mainMap}}{
		for e:=x.l.Front();e!=nil;{
			next:=e.Next()
			for _,t:=range e.Value.(entry).object.Tags{if t==tag{drop(x.l,x.m,e);total++;break}}
			e=next
		}
	}
	return total
}
