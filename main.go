package main

import (
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type waiter struct {
	ch   chan string
	done atomic.Bool
}

type queue struct {
	mu      sync.Mutex
	msgs    []string
	waiters []*waiter
}

var (
	mu     sync.Mutex
	queues = map[string]*queue{}
)

func getQueue(name string) *queue {
	mu.Lock()
	defer mu.Unlock()
	if queues[name] == nil {
		queues[name] = &queue{}
	}
	return queues[name]
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage: go run main.go <url>")
		os.Exit(1)
	}

	http.HandleFunc("PUT /{queue}", func(w http.ResponseWriter, r *http.Request) {
		v := r.URL.Query().Get("v")
		if v == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		q := getQueue(r.PathValue("queue"))
		q.mu.Lock()
		for len(q.waiters) > 0 {
			wt := q.waiters[0]
			q.waiters = q.waiters[1:]
			if wt.done.CompareAndSwap(false, true) {
				wt.ch <- v
				q.mu.Unlock()
				return
			}
		}
		q.msgs = append(q.msgs, v)
		q.mu.Unlock()
	})

	http.HandleFunc("GET /{queue}", func(w http.ResponseWriter, r *http.Request) {
		q := getQueue(r.PathValue("queue"))
		q.mu.Lock()
		if len(q.msgs) > 0 {
			msg := q.msgs[0]
			q.msgs = q.msgs[1:]
			q.mu.Unlock()
			fmt.Fprint(w, msg)
			return
		}

		timeoutStr := r.URL.Query().Get("timeout")
		if timeoutStr == "" {
			q.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}
		timeout, err := strconv.Atoi(timeoutStr)
		if err != nil || timeout <= 0 {
			q.mu.Unlock()
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		wt := &waiter{ch: make(chan string, 1)}
		q.waiters = append(q.waiters, wt)
		q.mu.Unlock()

		select {
		case msg := <-wt.ch:
			fmt.Fprint(w, msg)
		case <-time.After(time.Duration(timeout) * time.Second):
			if wt.done.CompareAndSwap(false, true) {
				q.mu.Lock()
				for i, w2 := range q.waiters {
					if w2 == wt {
						q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
						break
					}
				}
				q.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
			} else {
				fmt.Fprint(w, <-wt.ch)
			}
		}
	})
	if err := http.ListenAndServe(":"+os.Args[1], nil); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
