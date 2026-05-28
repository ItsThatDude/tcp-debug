package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	listenAddr = flag.String("listen", ":9000", "TCP listen address")
	httpAddr   = flag.String("metrics", ":9090", "Metrics HTTP address")
	nodeID     = flag.String("node-id", hostname(), "Node identity")
	heartbeat  = flag.Duration("heartbeat", 5*time.Second, "Heartbeat interval")
)

var (
	activeConnections int64
	totalConnections  int64
	totalDisconnects  int64

	connectionGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "tcp_active_connections",
			Help: "Current active TCP connections",
		},
	)

	connectionCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "tcp_total_connections",
			Help: "Total TCP connections accepted",
		},
	)

	disconnectionCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "tcp_total_disconnects",
			Help: "Total disconnected TCP sessions",
		},
	)
)

type server struct {
	listener net.Listener
	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
}

func main() {
	flag.Parse()

	runtime.GOMAXPROCS(runtime.NumCPU())

	prometheus.MustRegister(connectionGauge)
	prometheus.MustRegister(connectionCounter)
	prometheus.MustRegister(disconnectionCounter)

	go startMetricsServer()

	ctx, cancel := context.WithCancel(context.Background())

	s := &server{
		ctx:    ctx,
		cancel: cancel,
	}

	var err error
	s.listener, err = net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatalf("listen failed: %v", err)
	}

	log.Printf("TCP resiliency server starting")
	log.Printf("Node ID: %s", *nodeID)
	log.Printf("Listening on %s", *listenAddr)

	go s.handleSignals()

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				log.Printf("listener closed")
				s.wg.Wait()
				return
			default:
				log.Printf("accept error: %v", err)
				continue
			}
		}

		s.wg.Add(1)

		go func() {
			defer s.wg.Done()
			handleConnection(ctx, conn)
		}()
	}
}

func handleConnection(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	atomic.AddInt64(&activeConnections, 1)
	atomic.AddInt64(&totalConnections, 1)

	connectionGauge.Inc()
	connectionCounter.Inc()

	clientAddr := conn.RemoteAddr().String()

	log.Printf("client connected: %s", clientAddr)

	defer func() {
		atomic.AddInt64(&activeConnections, -1)
		atomic.AddInt64(&totalDisconnects, 1)

		connectionGauge.Dec()
		disconnectionCounter.Inc()

		log.Printf("client disconnected: %s", clientAddr)
	}()

	reader := bufio.NewReader(conn)

	welcome := fmt.Sprintf(
		"WELCOME node=%s time=%s\n",
		*nodeID,
		time.Now().UTC().Format(time.RFC3339Nano),
	)

	_, _ = conn.Write([]byte(welcome))

	ticker := time.NewTicker(*heartbeat)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case t := <-ticker.C:
			msg := fmt.Sprintf(
				"HEARTBEAT node=%s active=%d timestamp=%s\n",
				*nodeID,
				atomic.LoadInt64(&activeConnections),
				t.UTC().Format(time.RFC3339Nano),
			)

			conn.SetWriteDeadline(time.Now().Add(5 * time.Second))

			if _, err := conn.Write([]byte(msg)); err != nil {
				return
			}

		default:
			conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))

			line, err := reader.ReadString('\n')

			if err != nil {
				netErr, ok := err.(net.Error)

				if ok && netErr.Timeout() {
					continue
				}

				return
			}

			line = strings.TrimSpace(line)

			if line == "PING" {
				_, _ = conn.Write([]byte("PONG\n"))
			} else if line == "INFO" {
				info := fmt.Sprintf(
					"NODE=%s ACTIVE=%d TOTAL=%d\n",
					*nodeID,
					atomic.LoadInt64(&activeConnections),
					atomic.LoadInt64(&totalConnections),
				)

				_, _ = conn.Write([]byte(info))
			} else {
				reply := fmt.Sprintf(
					"ECHO node=%s msg=%s\n",
					*nodeID,
					line,
				)

				_, _ = conn.Write([]byte(reply))
			}
		}
	}
}

func (s *server) handleSignals() {
	sigCh := make(chan os.Signal, 1)

	signal.Notify(
		sigCh,
		syscall.SIGTERM,
		syscall.SIGINT,
	)

	sig := <-sigCh

	log.Printf("received signal: %v", sig)

	s.cancel()

	if s.listener != nil {
		_ = s.listener.Close()
	}
}

func startMetricsServer() {
	http.Handle("/metrics", promhttp.Handler())

	log.Printf("metrics server listening on %s", *httpAddr)

	if err := http.ListenAndServe(*httpAddr, nil); err != nil {
		log.Fatalf("metrics server failed: %v", err)
	}
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}

	return h
}
