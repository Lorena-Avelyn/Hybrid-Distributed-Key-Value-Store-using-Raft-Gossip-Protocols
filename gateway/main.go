// Gateway: runs the three nodes, serves the dashboard and is the only public port.
package main

import (
	"embed"
	"encoding/json"
	"io"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"time"
)

//go:embed web
var web embed.FS

var (
	ids    = []string{"Node1", "Node2", "Node3"}
	ports  = map[string]string{"Node1": "8081", "Node2": "8082", "Node3": "8083"}
	mu     sync.Mutex
	procs  = map[string]*exec.Cmd{}
	client = &http.Client{Timeout: 5 * time.Second}
)

func start(id string) {
	mu.Lock()
	defer mu.Unlock()
	if procs[id] != nil {
		return
	}
	bin := "./node"
	if runtime.GOOS == "windows" {
		bin = ".\\node.exe"
	}
	cmd := exec.Command(bin, id, ports[id])
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		log.Println("start", id, err)
		return
	}
	procs[id] = cmd
	go func() {
		cmd.Wait()
		mu.Lock()
		defer mu.Unlock()
		if procs[id] == cmd {
			delete(procs, id)
		}
	}()
}

func stop(id string) {
	mu.Lock()
	defer mu.Unlock()
	if c := procs[id]; c != nil {
		c.Process.Kill()
		delete(procs, id)
	}
}

func get(id, path string) (int, []byte) {
	r, err := client.Get("http://localhost:" + ports[id] + path)
	if err != nil {
		return 502, []byte(err.Error())
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	return r.StatusCode, b
}

// status turns the node's "Name : value" text into a map.
func status(id string) map[string]string {
	code, b := get(id, "/status")
	if code != 200 {
		return nil
	}
	m := map[string]string{}
	for _, line := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(line, ":"); ok {
			m[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return m
}

func cluster(w http.ResponseWriter, r *http.Request) {
	nodes := []map[string]any{}
	for _, id := range ids {
		n := map[string]any{"id": id, "status": status(id)}
		if code, b := get(id, "/members"); code == 200 {
			n["members"] = json.RawMessage(b)
		}
		if b, err := os.ReadFile("data/raft_" + id + ".json"); err == nil && json.Valid(b) {
			n["disk"] = json.RawMessage(b)
		}
		nodes = append(nodes, n)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(nodes)
}

func write(op string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := url.Values{"key": {r.FormValue("key")}, "value": {r.FormValue("value")}}
		for _, id := range ids {
			if status(id)["State"] == "Leader" {
				code, b := get(id, "/"+op+"?"+q.Encode())
				w.WriteHeader(code)
				w.Write(b)
				return
			}
		}
		http.Error(w, "No leader right now. At least two nodes must be running.", 503)
	}
}

func control(w http.ResponseWriter, r *http.Request) {
	id := r.FormValue("id")
	if ports[id] == "" {
		http.Error(w, "Unknown node", 400)
		return
	}
	switch r.FormValue("action") {
	case "stop":
		stop(id)
	case "start":
		start(id)
	}
}

func main() {
	for _, id := range ids {
		start(id)
	}
	static, _ := fs.Sub(web, "web")
	http.Handle("/", http.FileServer(http.FS(static)))
	http.HandleFunc("GET /api/cluster", cluster)
	http.HandleFunc("POST /api/set", write("set"))
	http.HandleFunc("POST /api/delete", write("delete"))
	http.HandleFunc("POST /api/node", control)
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Println("Dashboard on http://localhost:" + port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
