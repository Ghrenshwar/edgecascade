package cdn

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)
func TestSingleFlight(t *testing.T){
	var calls atomic.Int64
	release:=make(chan struct{})
	node:=NewNode(16,"window-tinylfu",func(context.Context,string)(Object,error){calls.Add(1);<-release;return Object{Body:[]byte("value")},nil})
	var wg sync.WaitGroup
	for i:=0;i<500;i++{wg.Add(1);go func(){defer wg.Done();v,_,e:=node.Get(context.Background(),"a");if e!=nil||string(v.Body)!="value"{t.Errorf("unexpected fetch response %v",e)}}()}
	deadline:=time.Now().Add(2*time.Second);for node.Stats().Coalesced<499&&time.Now().Before(deadline){time.Sleep(time.Millisecond)}
	close(release);wg.Wait();if calls.Load()!=1{t.Fatalf("wanted one origin fetch, got %d",calls.Load())}
}
func TestCacheCapacityAndTTL(t *testing.T){
	for _,policy:=range []string{"lru","window-tinylfu"}{
		c:=NewCache(4,policy)
		for _,key:=range []string{"a","b","c","d","e","f"}{c.Get(key);c.Put(key,Object{Body:[]byte(key)})}
		if c.window.Len()+c.main.Len()>4{t.Fatal("cache exceeds capacity")}
		c.Put("expired",Object{Expires:time.Now().Add(-time.Second)});if _,ok:=c.Get("expired");ok{t.Fatal("expired entry returned")}
	}
}
func TestPurge(t *testing.T){c:=NewCache(8,"window-tinylfu");c.Put("a",Object{Tags:[]string{"products"}});c.Put("b",Object{Tags:[]string{"news"}});if c.Purge("products")!=1{t.Fatal("bad purge count")};if _,ok:=c.Get("a");ok{t.Fatal("tagged item remained")};if _,ok:=c.Get("b");!ok{t.Fatal("unrelated item deleted")}}
func TestPurgeMidFlight(t *testing.T){
	started:=make(chan struct{});release:=make(chan struct{});done:=make(chan struct{})
	node:=NewNode(8,"lru",func(context.Context,string)(Object,error){close(started);<-release;return Object{Tags:[]string{"x"}},nil})
	go func(){defer close(done);node.Get(context.Background(),"a")}();<-started;node.Purge("x");close(release);<-done
	if _,ok:=node.Cache.Get("a");ok{t.Fatal("purged in-flight response repopulated cache")}
}
func TestHashRingStable(t *testing.T){
	b:=[]*Backend{{ID:"a"},{ID:"b"},{ID:"c"}};p:=NewPool(b);q:=NewPool(b)
	for _,key:=range []string{"x","y","z","one","two"}{first:=p.Order(key);second:=q.Order(key);if len(first)!=3||first[0]!=second[0]{t.Fatal("hash mapping not stable")};if first[0]==first[1]||first[1]==first[2]||first[0]==first[2]{t.Fatal("duplicates")}}
}
func TestBreaker(t *testing.T){
	var failed atomic.Int64;var good atomic.Int64
	a:=&Backend{ID:"a",Fetch:func(context.Context,string)(Object,error){failed.Add(1);return Object{},errors.New("down")}}
	b:=&Backend{ID:"b",Fetch:func(context.Context,string)(Object,error){good.Add(1);return Object{},nil}}
	p:=NewPool([]*Backend{a,b});key:="";for i:=0;i<1000;i++{candidate:=string(rune(i));if p.Order(candidate)[0]==0{key=candidate;break}}
	for i:=0;i<6;i++{if _,e:=p.Get(context.Background(),key);e!=nil{t.Fatal(e)}}
	if failed.Load()!=3||good.Load()!=6{t.Fatalf("breaker failed: primary %d backup %d",failed.Load(),good.Load())}
}
func TestExperiments(t *testing.T){
	for _,scenario:=range []string{"burst","cache","failover","purge"}{r,e:=Run(scenario);if e!=nil{t.Fatal(e)};switch scenario{case "burst":if r.Requests!=500||r.OriginFetches!=1{t.Fatalf("burst %+v",r)};case "cache":if r.CacheHits<r.LRUHits{t.Fatalf("cache %+v",r)};case "purge":if r.OriginFetches!=2{t.Fatalf("purge %+v",r)};case "failover":if r.Failovers!=5||r.OriginFetches!=5{t.Fatalf("failover %+v",r)}}}
}
func BenchmarkWindowTinyLFU(b *testing.B){c:=NewCache(256,"window-tinylfu");b.RunParallel(func(pb *testing.PB){for pb.Next(){if _,ok:=c.Get("hot");!ok{c.Put("hot",Object{Body:[]byte("x")})}}})}
