package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	walletDB   = "postgres://payments:payments@localhost:5432/wallet?sslmode=disable"
	transferDB = "postgres://payments:payments@localhost:5432/transfer?sslmode=disable"
)

// deposit is what each customer starts with: $50, in cents.
const deposit = 5000

func main() {
	gateway := flag.String("gateway", "http://localhost:8080", "the API")
	customers := flag.Int("customers", 20, "how many customers send each other money")
	rate := flag.Int("rate", 20, "transfers a second")
	duration := flag.Duration("duration", time.Minute, "how long to send transfers for")
	flag.Parse()

	// The run lasts as long as it takes; Ctrl-C stops it.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	g := gameDay{
		client:    newClient(*gateway),
		customers: *customers,
		rate:      *rate,
		duration:  *duration,
	}

	ok, err := g.run(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		os.Exit(2)
	}
	if !ok {
		os.Exit(1)
	}

}

// gameDay is 1 run: customers, the load, the faults, and the checks
type gameDay struct {
	client    *client
	customers int
	rate      int
	duration  time.Duration
	start     time.Time
}

// run reports whether every invariant held. An error means we couldn't tell.
func (g *gameDay) run(ctx context.Context) (bool, error) {
	chk, err := connect(ctx)
	if err != nil {
		return false, err
	}
	l, err := g.signUp(ctx)
	if err != nil {
		return false, err
	}

	g.start = time.Now()
	g.print("sending %d transfers a second, for %s", g.rate, g.duration)

	var wg sync.WaitGroup
	wg.Go(func() {
		l.run(ctx, g.rate, g.duration)
	})
	done := make(chan struct{})

	go func() {
		wg.Wait()
		close(done)
	}()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for running := true; running; {
		select {
		case <-ticker.C:
			g.progress(ctx, chk, l)
		case <-done:
			running = false
		}
	}

	if ctx.Err() != nil {
		return false, ctx.Err()
	}

	g.print("load done: %s transfers sent, %s retries", thousands(l.started.Load()), thousands(g.client.retries.Load()))
	return true, nil
}

// connect opens pools on the wallet's and transfer service's DBs
func connect(ctx context.Context) (*checker, error) {
	wallet, err := pgxpool.New(ctx, walletDB)
	if err != nil {
		return nil, err
	}

	transfer, err := pgxpool.New(ctx, transferDB)
	if err != nil {
		return nil, err
	}

	return &checker{
		wallet:   wallet,
		transfer: transfer,
	}, nil
}

// signUp creates the customers, with $50 each, and one more, whose wallet is in euros.
func (g *gameDay) signUp(ctx context.Context) (*load, error) {
	l := &load{client: g.client}
	run := time.Now().Unix()
	for i := range g.customers {
		c, err := g.client.signUp(ctx, fmt.Sprintf("chaos-%d-%d@example.com", run, i), "USD", deposit)
		if err != nil {
			return nil, err
		}
		l.customers = append(l.customers, c)
	}
	var err error
	l.elsewhere, err = g.client.signUp(ctx, fmt.Sprintf("chaos-%d-eur@example.com", run), "EUR", 0)
	if err != nil {
		return nil, err
	}
	fmt.Printf("%d customers with %s each, and a wallet in euros\n", g.customers, dollars(deposit))
	return l, nil
}

// progress prints what the load has sent, where our transfers are, and how many events wait in the outboxes.
func (g *gameDay) progress(ctx context.Context, chk *checker, l *load) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	sent := fmt.Sprintf("sent %4d  retried %4d", l.started.Load(), g.client.retries.Load())
	s, err := chk.status(ctx, l.wallets())
	if err != nil {
		msg := err.Error()
		g.print("%s │ \x1b[31m%s\x1b[0m", sent, msg[:min(len(msg), 60)])
		return
	}
	g.print("%s │ in flight %3d  completed %4d  failed %3d  reversed %2d │ outbox %3d",
		sent, s.inFlight(), s.states["completed"], s.states["failed"], s.states["reversed"], s.outbox)
}

// thousands formats n like 1,234.
func thousands[N int | int64](n N) string {
	s := fmt.Sprint(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// print prints a line, after how long the run has been going.
func (g *gameDay) print(format string, args ...any) {
	fmt.Printf("%4.0fs  %s\n", time.Since(g.start).Seconds(), fmt.Sprintf(format, args...))
}

// dollars formats cents like $1,234.56.
func dollars(cents int64) string {
	return fmt.Sprintf("$%s.%02d", thousands(cents/100), cents%100)
}
