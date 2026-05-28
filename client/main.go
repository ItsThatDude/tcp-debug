package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	target            = flag.String("target", "127.0.0.1:9000", "Server address")
	connections       = flag.Int("connections", 1000, "Concurrent connections")
	heartbeatTimeout  = flag.Duration("heartbeat-timeout", 15*time.Second, "Heartbeat timeout")
	messageInterval   = flag.Duration("message-interval", 30*time.Second, "Application message interval")
	reconnectDelay    = flag.Duration("reconnect-delay", 1*time.Second, "Initial reconnect delay")
	maxReconnectDelay = flag.Duration("max-reconnect-delay", 30*time.Second, "Maximum reconnect delay")
	backoff           = flag.Bool("backoff", true, "Enable exponential reconnect backoff")
	metricsAddr       = flag.String("metrics", ":9091", "Metrics HTTP address")
)

var (
	activeConnections int64
	totalConnections  int64
	totalReconnects   int64
	totalFailures     int64

	nodeCounters sync.Map

	activeGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "client_active_connections",
			Help: "Active client TCP connections",
		},
	)

	connectionCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "client_total_connections",
			Help: "Total successful client connections",
		},
	)

	reconnectCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "client_total_reconnects",
			Help: "Total reconnect attempts",
		},
	)

	failureCounter = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "client_total_failures",
			Help: "Total failed connections",
		},
	)

	reconnectHistogram = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "client_reconnect_duration_seconds",
			Help:    "Reconnect latency",
			Buckets: prometheus.DefBuckets,
		},
	)
)

func main() {
	flag.Parse()

	rand.Seed(time.Now().UnixNano())

	prometheus.MustRegister(
		activeGauge,
		connectionCounter,
		reconnectCounter,
		failureCounter,
		reconnectHistogram,
	)

	go startMetrics()

	ctx, cancel := context.WithCancel(context.Background())

	var wg sync.WaitGroup

	for i := 0; i < *connections; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()
			runClient(ctx, id)
		}(i)
	}

	go handleSignals(cancel)

	log.Printf("started %d clients", *connections)

	ticker := time.NewTicker(30 * time.Second)

	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return

		case <-ticker.C:
			printStats()
		}
	}
}

func runClient(ctx context.Context, id int) {
	delay := *reconnectDelay

	for {
		select {
		case <-ctx.Done():
			return

		default:
		}

		start := time.Now()

		conn, err := net.Dial("tcp", *target)
		if err != nil {
			atomic.AddInt64(&totalFailures, 1)
			failureCounter.Inc()

			sleepWithContext(ctx, delay)

			if *backoff {
				delay *= 2

				if delay > *maxReconnectDelay {
					delay = *maxReconnectDelay
				}
			}

			continue
		}

		reconnectHistogram.Observe(time.Since(start).Seconds())

		delay = *reconnectDelay

		atomic.AddInt64(&activeConnections, 1)
		atomic.AddInt64(&totalConnections, 1)

		activeGauge.Inc()
		connectionCounter.Inc()

		handleConnection(ctx, id, conn)

		atomic.AddInt64(&activeConnections, -1)
		atomic.AddInt64(&totalReconnects, 1)

		activeGauge.Dec()
		reconnectCounter.Inc()

		sleepWithContext(ctx, delay)
	}
}

func handleConnection(ctx context.Context, id int, conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)

	lastHeartbeat := time.Now()

	msgTicker := time.NewTicker(*messageInterval)
	defer msgTicker.Stop()

	go func() {
		for {
			select {
			case <-ctx.Done():
				_ = conn.Close()
				return

			default:
				if time.Since(lastHeartbeat) > *heartbeatTimeout {
					log.Printf("client %d heartbeat timeout", id)
					_ = conn.Close()
					return
				}

				time.Sleep(1 * time.Second)
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return

		case <-msgTicker.C:
			msg := fmt.Sprintf("PING client=%d ts=%d\n", id, time.Now().UnixNano())

			conn.SetWriteDeadline(time.Now().Add(5 * time.Second))

			if _, err := conn.Write([]byte(msg)); err != nil {
				return
			}

		default:
			conn.SetReadDeadline(time.Now().Add(1 * time.Second))

			line, err := reader.ReadString('\n')

			if err != nil {
				netErr, ok := err.(net.Error)

				if ok && netErr.Timeout() {
					continue
				}

				return
			}

			line = strings.TrimSpace(line)

			processMessage(line)

			lastHeartbeat = time.Now()
		}
	}
}

func processMessage(msg string) {
	if strings.Contains(msg, "node=") {
		parts := strings.Fields(msg)

		for _, p := range parts {
			if strings.HasPrefix(p, "node=") {
				node := strings.TrimPrefix(p, "node=")

				v, _ := nodeCounters.LoadOrStore(node, new(int64))

				counter := v.(*int64)

				atomic.AddInt64(counter, 1)
			}
		}
	}
}

func printStats() {
	log.Printf(
		"active=%d total=%d reconnects=%d failures=%d",
		atomic.LoadInt64(&activeConnections),
		atomic.LoadInt64(&totalConnections),
		atomic.LoadInt64(&totalReconnects),
		atomic.LoadInt64(&totalFailures),
	)

	nodeCounters.Range(func(key, value interface{}) bool {
		node := key.(string)
		count := atomic.LoadInt64(value.(*int64))

		log.Printf("node_distribution node=%s messages=%d", node, count)

		return true
	})
}

func startMetrics() {
	http.Handle("/metrics", promhttp.Handler())

	log.Printf("metrics server listening on %s", *metricsAddr)

	if err := http.ListenAndServe(*metricsAddr, nil); err != nil {
		log.Fatalf("metrics failed: %v", err)
	}
}

func handleSignals(cancel context.CancelFunc) {
	sigCh := make(chan os.Signal, 1)

	signal.Notify(
		sigCh,
		syscall.SIGTERM,
		syscall.SIGINT,
	)

	sig := <-sigCh

	log.Printf("received signal: %v", sig)

	cancel()
}

func sleepWithContext(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)

	defer t.Stop()

	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
