package main
import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/Ghrenshwar/edgecascade/internal/cdn"
)
//go:embed web/*
var assets embed.FS
var validKey=regexp.MustCompile("^[a-zA-Z0-9/_-]{1,120}$")
func writeJSON(w http.ResponseWriter,v any){w.Header().Set("Content-Type","application/json");w.Header().Set("Cache-Control","no-store");json.NewEncoder(w).Encode(v)}
func main(){
	role:=os.Getenv("EDGE_ROLE");if role==""{role="demo"}
	id:=os.Getenv("EDGE_ID");if id==""{id=role}
	port:=os.Getenv("PORT");if port==""{port="8080"}
	mux:=http.NewServeMux()
	mux.HandleFunc("GET /health",func(w http.ResponseWriter,r *http.Request){writeJSON(w,map[string]any{"status":"ok","role":role,"id":id})})
	if role=="demo"||role=="router" {
		webFS,_:=fs.Sub(assets,"web");mux.Handle("/",http.FileServer(http.FS(webFS)))
		sem:=make(chan struct{},4)
		mux.HandleFunc("GET /api/run",func(w http.ResponseWriter,r *http.Request){
			select{case sem<-struct{}{}:defer func(){<-sem}();default:http.Error(w,"Busy; try again",http.StatusTooManyRequests);return}
			res,err:=cdn.Run(r.URL.Query().Get("scenario"));if err!=nil{http.Error(w,err.Error(),400);return};writeJSON(w,res)
		})
	}
	if role!="demo" {
		var get func(context.Context,string)(cdn.Object,string,error)
		var node *cdn.Node
		var pool *cdn.Pool
		if role=="origin" {
			get=func(_ context.Context,key string)(cdn.Object,string,error){return cdn.Object{Body:[]byte("EdgeCascade origin content / "+key),Tags:[]string{strings.Split(key,"/")[0]},Expires:time.Now().Add(60*time.Second)},"ORIGIN",nil}
		} else {
			endpoints:=strings.Split(os.Getenv("UPSTREAMS"),",");backends:=[]*cdn.Backend{}
			client:=&http.Client{Timeout:2*time.Second, CheckRedirect:func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}}
			for _,raw:=range endpoints{
				if raw==""{continue};base,err:=url.Parse(raw);if err!=nil||base.Scheme!="http"||base.Host==""{log.Fatal("invalid operator-configured upstream")}
				backendURL:=strings.TrimRight(base.String(),"/")
				backends=append(backends,&cdn.Backend{ID:backendURL,Fetch:func(ctx context.Context,key string)(cdn.Object,error){
					request,err:=http.NewRequestWithContext(ctx,"GET",backendURL+"/content/"+key,nil);if err!=nil{return cdn.Object{},err}
					response,err:=client.Do(request);if err!=nil{return cdn.Object{},err};defer response.Body.Close()
					if response.StatusCode!=200{return cdn.Object{},fmt.Errorf("upstream status %d",response.StatusCode)}
					body,err:=io.ReadAll(io.LimitReader(response.Body,1<<20));return cdn.Object{Body:body,Tags:strings.Split(response.Header.Get("X-Cache-Tags"),","),Expires:time.Now().Add(30*time.Second)},err
				}})
			}
			if len(backends)==0{log.Fatal("UPSTREAMS required")};pool=cdn.NewPool(backends)
			if role=="router"{get=func(ctx context.Context,key string)(cdn.Object,string,error){v,e:=pool.Get(ctx,key);return v,"ROUTED",e}}else{node=cdn.NewNode(128,"window-tinylfu",pool.Get);get=node.Get}
		}
		mux.HandleFunc("GET /content/{key...}",func(w http.ResponseWriter,r *http.Request){
			key:=r.PathValue("key");if !validKey.MatchString(key){http.Error(w,"invalid key",400);return}
			v,status,err:=get(r.Context(),key);if err!=nil{http.Error(w,"upstream unavailable",503);return}
			w.Header().Set("Content-Type","text/plain; charset=utf-8");w.Header().Set("X-Cache",status);w.Header().Set("X-Cache-Tags",strings.Join(v.Tags,","));w.Header().Set("X-Node",id);w.Write(v.Body)
		})
		// Operators can purge one node using a configured secret; the public demo never exposes this endpoint.
		mux.HandleFunc("POST /admin/purge",func(w http.ResponseWriter,r *http.Request){
			secret:=os.Getenv("ADMIN_TOKEN");if secret==""||r.Header.Get("Authorization")!="Bearer "+secret{http.Error(w,"forbidden",403);return}
			tag:=r.URL.Query().Get("tag");if node==nil||!validKey.MatchString(tag){http.Error(w,"invalid node or tag",400);return};writeJSON(w,map[string]int{"removed":node.Purge(tag)})
		})
		mux.HandleFunc("GET /metrics",func(w http.ResponseWriter,r *http.Request){
			w.Header().Set("Content-Type","text/plain; version=0.0.4")
			var st cdn.Stats;if node!=nil{st=node.Stats()};var fail uint64;if pool!=nil{fail=pool.Failovers()}
			for _,m:=range []struct{key string;value uint64}{{"requests",st.Requests},{"hits",st.Hits},{"misses",st.Misses},{"coalesced",st.Coalesced},{"fetches",st.Fetches},{"errors",st.Errors},{"failovers",fail}}{
				fmt.Fprintf(w,"# TYPE edgecascade_%s_total counter\nedgecascade_%s_total{node=%q} %d\n",m.key,m.key,id,m.value)
			}
		})
	}
	server:=&http.Server{Addr:":"+port,Handler:mux,ReadHeaderTimeout:3*time.Second,WriteTimeout:12*time.Second,IdleTimeout:30*time.Second,MaxHeaderBytes:1<<16}
	log.Printf("EdgeCascade %s listening on :%s",id,port);log.Fatal(server.ListenAndServe())
}
