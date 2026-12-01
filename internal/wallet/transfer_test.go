package wallet_test

import (
	"errors"
	"sync"
	"testing"

	"github.com/chuongtran01/payments/internal/wallet"
	"github.com/google/uuid"
)

func usd(cents int64) wallet.Money {
	return wallet.Money{Amount: cents, Currency: "USD"}
}

func newWallet(t *testing.T, svc *wallet.Service, amount int64) uuid.UUID {
	t.Helper()
	w, err := svc.CreateWallet(t.Context(), uuid.NewString(), "USD")
	if err != nil {
		t.Fatalf("create wallet: %v", err)
	}
	if amount > 0 {
		if _, err := svc.Deposit(t.Context(), w.ID, usd(amount)); err != nil {
			t.Fatalf("deposit: %v", err)
		}
	}
	return w.ID
}

func concurrently(n int, fn func() error) []error {
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			errs[i] = fn()
		})
	}
	close(start) // the starting gun: every goroutine is waiting on it
	wg.Wait()
	return errs
}

func tally(t *testing.T, errs []error) (ok, refused int) {
	t.Helper()
	var failed []error
	for _, err := range errs {
		switch {
		case err == nil:
			ok++
		case errors.Is(err, wallet.ErrInsufficientFunds):
			refused++
		default:
			failed = append(failed, err)
		}
	}
	if len(failed) > 0 {
		t.Errorf("%d of %d transfers failed, the first with: %v", len(failed), len(errs), failed[0])
	}
	return ok, refused
}

func TestTransferCannotOverdraw(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	svc := wallet.NewService(s)
	alice, bob := newWallet(t, svc, 1000), newWallet(t, svc, 0)
	// Ten transfers of $5 out of a $10 wallet, all at once: two can succeed.
	errs := concurrently(10, func() error {
		_, err := svc.Transfer(t.Context(), alice.String(), bob.String(), usd(500))
		return err
	})
	if ok, _ := tally(t, errs); ok != 2 {
		t.Errorf("%d transfers succeeded, want 2", ok)
	}
	if got := balance(t, s, alice); got != 0 {
		t.Errorf("alice's balance = %d, want 0", got)
	}
}
