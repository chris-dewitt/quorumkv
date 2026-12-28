package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type group struct {
	nodes   [3]*node
	ports   [3]int
	dirs    [3]string
	servers [3]*httptest.Server
}

func (g *group) stop(i int) {
	if g.nodes[i] != nil {
		g.servers[i].Close()
		g.nodes[i].close()
		g.nodes[i] = nil
	}
}
func (g *group) launch(t testing.TB, i int, boot string) {
	n, e := start(g.dirs[i], g.ports[i], boot)
	if e != nil {
		t.Fatal(e)
	}
	g.nodes[i] = n
	g.servers[i] = httptest.NewServer(n)
}
func setup(t testing.TB) *group {
	g := new(group)
	var listeners []net.Listener
	for i := range g.ports {
		l, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		listeners = append(listeners, l)
		t.Cleanup(func() { l.Close() })
		g.ports[i] = l.Addr().(*net.TCPAddr).Port
		g.dirs[i] = t.TempDir()
	}
	for _, l := range listeners {
		l.Close()
	}
	t.Cleanup(func() {
		for i := range g.nodes {
			g.stop(i)
		}
	})
	g.launch(t, 1, "")
	g.launch(t, 2, "")
	g.launch(t, 0, fmt.Sprintf("%d,%d,%d", g.ports[0], g.ports[1], g.ports[2]))
	return g
}
func (g *group) leader(t testing.TB) int {
	until := time.Now().Add(15 * time.Second)
	for time.Now().Before(until) {
		for i, n := range g.nodes {
			if n != nil && n.r.State().String() == "Leader" && n.r.VerifyLeader().Error() == nil {
				return i
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no leader")
	return -1
}
func (g *group) request(t testing.TB, i int, method, value string, want int) string {
	t.Helper()
	req, e := http.NewRequest(method, g.servers[i].URL+"/kv/k", strings.NewReader(value))
	if e != nil {
		t.Fatal(e)
	}
	resp, e := g.servers[i].Client().Do(req)
	if e != nil {
		t.Fatal(e)
	}
	defer resp.Body.Close()
	b, e := io.ReadAll(resp.Body)
	if e != nil || resp.StatusCode != want {
		t.Fatalf("%s got %d %s %v", method, resp.StatusCode, b, e)
	}
	return string(b)
}
func TestCluster(t *testing.T) {
	g := setup(t)
	a := g.leader(t)
	g.request(t, a, "GET", "", 404)
	g.request(t, (a+1)%3, "GET", "", 503)
	g.request(t, a, "PUT", "one", 200)
	g.stop(a)
	b := g.leader(t)
	if g.request(t, b, "GET", "", 200) != "one" {
		t.Fatal("lost committed value")
	}
	g.request(t, b, "PUT", "two", 200)
	g.launch(t, a, "")
	index := g.nodes[b].r.AppliedIndex()
	until := time.Now().Add(10 * time.Second)
	for _, n := range g.nodes {
		for n.r.AppliedIndex() < index && time.Now().Before(until) {
			time.Sleep(25 * time.Millisecond)
		}
		if n.r.AppliedIndex() < index {
			t.Fatal("replica behind")
		}
		if e := n.r.Snapshot().Error(); e != nil {
			t.Fatal(e)
		}
	}
	g.request(t, b, "PUT", "three", 200)
	for i := range g.nodes {
		g.stop(i)
	}
	for i := range g.nodes {
		g.launch(t, i, "")
	}
	c := g.leader(t)
	if g.request(t, c, "GET", "", 200) != "three" {
		t.Fatal("restart lost log after snapshot")
	}
	g.stop((c + 1) % 3)
	g.stop((c + 2) % 3)
	g.request(t, c, "GET", "", 503)
	g.request(t, c, "PUT", "four", 503)
}
func TestBootstrap(t *testing.T) {
	for _, s := range []string{"1", "1,1,2", "2,1,3"} {
		if n, e := start(t.TempDir(), 1, s); e == nil {
			n.close()
			t.Fatal(s)
		}
	}
}
func BenchmarkPut(b *testing.B) {
	g := setup(b)
	i := g.leader(b)
	for b.Loop() {
		g.request(b, i, "PUT", "value", 200)
	}
}
