package cdn

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type Result struct {
	Scenario string `json:"scenario"`
	Description string `json:"description"`
	Requests int `json:"requests"`
	OriginFetches uint64 `json:"originFetches"`
	Edge Stats `json:"edge"`
	Shield Stats `json:"shield"`
	Failovers uint64 `json:"failovers"`
	CacheHits uint64 `json:"cacheHits"`
	LRUHits uint64 `json:"lruHits"`
	P95Ms float64 `json:"p95Ms"`
	Events []string `json:"events"`
}
func add(a,b Stats)Stats{return Stats{a.Requests+b.Requests,a.Hits+b.Hits,a.Misses+b.Misses,a.Coalesced+b.Coalesced,a.Fetches+b.Fetches,a.Errors+b.Errors}}
func Run(scenario string)(Result,error){
	r:=Result{Scenario:scenario,Events:[]string{}}
	var origins atomic.Uint64
	origin:=func(ctx context.Context,key string)(Object,error){
		origins.Add(1)
		select {case <-ctx.Done():return Object{},ctx.Err();case <-time.After(20*time.Millisecond):}
		return Object{Body:[]byte("content:"+key),Tags:[]string{"catalog"},Expires:time.Now().Add(time.Minute)},nil
	}
	primary:=&Backend{ID:"origin-a",Fetch:origin}
	backup:=&Backend{ID:"origin-b",Fetch:origin}
	originPool:=NewPool([]*Backend{primary,backup})
	shields:=[]*Node{NewNode(128,"window-tinylfu",originPool.Get),NewNode(128,"window-tinylfu",originPool.Get)}
	sb:=[]*Backend{}
	for i,n:=range shields{node:=n;sb=append(sb,&Backend{ID:fmt.Sprintf("shield-%d",i),Fetch:func(ctx context.Context,key string)(Object,error){v,_,e:=node.Get(ctx,key);return v,e}})}
	shieldPool:=NewPool(sb)
	edges:=[]*Node{};eb:=[]*Backend{}
	for i:=0;i<3;i++{node:=NewNode(32,"window-tinylfu",shieldPool.Get);edges=append(edges,node);eb=append(eb,&Backend{ID:fmt.Sprintf("edge-%d",i),Fetch:func(ctx context.Context,key string)(Object,error){v,_,e:=node.Get(ctx,key);return v,e}})}
	edgePool:=NewPool(eb)
	var mu sync.Mutex; latencies:=[]float64{}
	request:=func(key string)error{
		begin:=time.Now();_,err:=edgePool.Get(context.Background(),key);mu.Lock();latencies=append(latencies,float64(time.Since(begin).Microseconds())/1000);mu.Unlock();return err
	}
	switch scenario {
	case "burst":
		r.Description="500 goroutines request the same cold object through the actual cache hierarchy and hash ring."
		start:=make(chan struct{});var wg sync.WaitGroup
		var failed atomic.Uint64
		for i:=0;i<500;i++{wg.Add(1);go func(){defer wg.Done();<-start;if request("catalog/hero")!=nil{failed.Add(1)}}()}
		close(start);wg.Wait()
		if failed.Load()!=0{return r,fmt.Errorf("%d requests failed",failed.Load())}
		r.Events=append(r.Events,"500 requests routed to a consistent edge; duplicate misses waited on a single in-flight fetch.")
	case "cache":
		r.Description="Deterministic scan-pollution workload compares actual cache algorithms, with 8 repeated hot keys and unique cold scans."
		wt:=NewCache(32,"window-tinylfu");lru:=NewCache(32,"lru")
		access:=func(key string){r.Requests++;for i,c:=range []*Cache{wt,lru}{if _,ok:=c.Get(key);ok{if i==0{r.CacheHits++}else{r.LRUHits++}}else{c.Put(key,Object{Body:[]byte(key)})}}}
		for round:=0;round<40;round++{for i:=0;i<80;i++{access(fmt.Sprintf("hot-%d",i%8))};for i:=0;i<64;i++{access(fmt.Sprintf("scan-%d-%d",round,i))}}
		r.Events=append(r.Events,"Both caches used capacity 32; each saw the same workload. This is a synthetic workload, not production traffic.")
		return r,nil
	case "failover":
		r.Description="Three failures open a circuit breaker; a backup origin serves requests while the failed origin is skipped."
		primary.Fetch=func(context.Context,string)(Object,error){return Object{},errors.New("injected origin outage")}
		var candidate string
		for i:=0;i<1000;i++{k:=fmt.Sprintf("object-%d",i);if originPool.Order(k)[0]==0{candidate=k;break}}
		if candidate==""{return r,errors.New("could not find primary key")}
		for i:=0;i<5;i++{begin:=time.Now();_,err:=originPool.Get(context.Background(),candidate);latencies=append(latencies,float64(time.Since(begin).Microseconds())/1000);if err!=nil{return r,err}}
		r.Events=append(r.Events, "Injected failure at origin-a. After three attempts, the breaker opens for two seconds.", "Backup origin handled all five requests.")
	case "purge":
		r.Description="Warm the object, hit cache, invalidate by tag across every cache node, then refetch."
		for i:=0;i<2;i++{if err:=request("catalog/hero");err!=nil{return r,err}}
		removed:=0;for _,n:=range edges{removed+=n.Purge("catalog")};for _,n:=range shields{removed+=n.Purge("catalog")}
		if err:=request("catalog/hero");err!=nil{return r,err}
		r.Events=append(r.Events,fmt.Sprintf("Purged %d cached copies by tag catalog.",removed),"Next request refetched from origin.")
	default:return r,errors.New("choose burst, cache, failover, or purge")
	}
	r.Requests=len(latencies);r.OriginFetches=origins.Load()
	for _,n:=range edges{r.Edge=add(r.Edge,n.Stats())};for _,n:=range shields{r.Shield=add(r.Shield,n.Stats())}
	r.Failovers=edgePool.Failovers()+shieldPool.Failovers()+originPool.Failovers()
	sort.Float64s(latencies);if len(latencies)>0{r.P95Ms=latencies[(len(latencies)-1)*95/100]}
	return r,nil
}
