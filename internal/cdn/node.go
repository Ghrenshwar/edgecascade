package cdn

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type Fetch func(context.Context,string)(Object,error)
type Stats struct { Requests uint64 `json:"requests"`; Hits uint64 `json:"hits"`; Misses uint64 `json:"misses"`; Coalesced uint64 `json:"coalesced"`; Fetches uint64 `json:"fetches"`; Errors uint64 `json:"errors"` }
type flight struct { done chan struct{}; value Object; err error }
type Node struct { Cache *Cache; Upstream Fetch; mu sync.Mutex; flights map[string]*flight; epoch uint64; requests,hits,misses,coalesced,fetches,errs atomic.Uint64 }
func NewNode(capacity int,policy string,upstream Fetch)*Node{
	return &Node{Cache:NewCache(capacity,policy),Upstream:upstream,flights:map[string]*flight{}}
}
func(n *Node)Get(ctx context.Context,key string)(Object,string,error){
	n.requests.Add(1)
	n.mu.Lock()
	if v,ok:=n.Cache.Get(key);ok{n.hits.Add(1);n.mu.Unlock();return v,"HIT",nil}
	n.misses.Add(1)
	if f:=n.flights[key];f!=nil{
		n.coalesced.Add(1);n.mu.Unlock()
		select {case <-f.done:return f.value,"COALESCED",f.err;case <-ctx.Done():return Object{},"CANCELLED",ctx.Err()}
	}
	f:=&flight{done:make(chan struct{})};n.flights[key]=f;generation:=n.epoch;n.mu.Unlock()
	n.fetches.Add(1)
	// Independent bounded context prevents a disconnected first client from cancelling followers.
	fetchCtx,cancel:=context.WithTimeout(context.Background(),3*time.Second)
	v,err:=n.Upstream(fetchCtx,key);cancel()
	n.mu.Lock()
	if err==nil && generation==n.epoch{n.Cache.Put(key,v)}
	if err!=nil{n.errs.Add(1)}
	f.value,f.err=v,err;delete(n.flights,key);close(f.done);n.mu.Unlock()
	return v,"MISS",err
}
func(n *Node)Purge(tag string)int{n.mu.Lock();defer n.mu.Unlock();n.epoch++;return n.Cache.Purge(tag)}
func(n *Node)Stats()Stats{return Stats{n.requests.Load(),n.hits.Load(),n.misses.Load(),n.coalesced.Load(),n.fetches.Load(),n.errs.Load()}}

type Backend struct { ID string; Fetch Fetch; mu sync.Mutex; failures int; until time.Time; probing bool }
func(b *Backend)allow()bool{b.mu.Lock();defer b.mu.Unlock();if b.until.IsZero(){return true};if time.Now().Before(b.until)||b.probing{return false};b.probing=true;return true}
func(b *Backend)record(err error){b.mu.Lock();defer b.mu.Unlock();b.probing=false;if err==nil{b.failures=0;b.until=time.Time{};return};b.failures++;if b.failures>=3{b.until=time.Now().Add(2*time.Second)}}
type point struct{hash uint64;index int}
type Pool struct{backends []*Backend;ring []point;failovers atomic.Uint64}
func ringHash(key string)uint64{h:=fnv.New64a();h.Write([]byte(key));return h.Sum64()}
func NewPool(backends []*Backend)*Pool{
	p:=&Pool{backends:backends}
	for i,b:=range backends{for v:=0;v<64;v++{p.ring=append(p.ring,point{ringHash(fmt.Sprintf("%s#%d",b.ID,v)),i})}}
	sort.Slice(p.ring,func(i,j int)bool{return p.ring[i].hash<p.ring[j].hash})
	return p
}
func(p *Pool)Order(key string)[]int{
	if len(p.ring)==0{return nil}
	start:=sort.Search(len(p.ring),func(i int)bool{return p.ring[i].hash>=ringHash(key)});if start==len(p.ring){start=0}
	out:=make([]int,0,len(p.backends));seen:=map[int]bool{}
	for i:=0;i<len(p.ring);i++{x:=p.ring[(start+i)%len(p.ring)].index;if !seen[x]{seen[x]=true;out=append(out,x)}}
	return out
}
func(p *Pool)Get(ctx context.Context,key string)(Object,error){
	var last error=errors.New("no healthy backend")
	for i,idx:=range p.Order(key){
		if i>0{p.failovers.Add(1)}
		b:=p.backends[idx];if !b.allow(){continue}
		v,err:=b.Fetch(ctx,key);b.record(err);if err==nil{return v,nil};last=err
	}
	return Object{},last
}
func(p *Pool)Failovers()uint64{return p.failovers.Load()}
