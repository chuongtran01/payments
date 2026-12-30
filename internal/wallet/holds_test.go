package wallet_test

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"slices"
	"testing"

	walletv1 "github.com/chuongtran01/payments/gen/wallet/v1"
	"github.com/chuongtran01/payments/internal/platform/apperr"
	"github.com/chuongtran01/payments/internal/wallet"
	"github.com/chuongtran01/payments/internal/wallet/walletevents"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// freeze freezes a wallet: there's no API for it, only support does it.
func freeze(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), "UPDATE accounts SET frozen = true WHERE id = $1", id); err != nil {
		t.Fatalf("freeze %s: %v", id, err)
	}
}

func TestHoldsCannotOverdraw(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	svc := wallet.NewService(s)
	alice := newWallet(t, svc, 1000)
	// Ten holds of $5 on a $10 wallet, all at once: two can be placed.
	errs := concurrently(10, func() error {
		_, err := svc.Hold(t.Context(), uuid.New(), alice, usd(500))
		return err
	})
	if ok, _ := tally(t, errs); ok != 2 {
		t.Errorf("%d holds placed, want 2", ok)
	}
	if got := balance(t, s, alice); got != 0 {
		t.Errorf("alice's balance = %d, want 0: the held money is set aside", got)
	}
}

func TestPlacingAHoldTwice(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	svc := wallet.NewService(s)
	alice := newWallet(t, svc, 1000)
	id := uuid.New()

	first, err := svc.Hold(t.Context(), id, alice, usd(300))
	if err != nil {
		t.Fatalf("hold: %v", err)
	}
	// The saga's retry: same ID, same terms. Nothing more is held.
	again, err := svc.Hold(t.Context(), id, alice, usd(300))
	if err != nil || again.HoldTxID != first.HoldTxID {
		t.Fatalf("retry = %+v, %v; want the first hold", again, err)
	}
	if got := balance(t, s, alice); got != 700 {
		t.Errorf("balance = %d, want 700: held once", got)
	}
	// The same ID with different terms is a bug, not a retry.
	if _, err := svc.Hold(t.Context(), id, alice, usd(400)); !errors.Is(err, apperr.ErrConflict) {
		t.Errorf("different amount: err = %v, want a conflict", err)
	}
}

func TestSettlingAHoldTwice(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	svc := wallet.NewService(s)
	alice, bob, carol := newWallet(t, svc, 1000), newWallet(t, svc, 0), newWallet(t, svc, 0)

	captured := uuid.New()
	if _, err := svc.Hold(t.Context(), captured, alice, usd(300)); err != nil {
		t.Fatalf("hold: %v", err)
	}
	first, err := svc.Capture(t.Context(), captured, bob)
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	// A retry of the capture changes nothing, and says it worked.
	again, err := svc.Capture(t.Context(), captured, bob)
	if err != nil || *again.SettleTxID != *first.SettleTxID {
		t.Fatalf("capture again = %+v, %v; want the first capture", again, err)
	}
	// Anything else on a captured hold is refused.
	if _, err := svc.Capture(t.Context(), captured, carol); !errors.Is(err, wallet.ErrHoldSettled) {
		t.Errorf("capture into another wallet: err = %v, want %v", err, wallet.ErrHoldSettled)
	}
	if _, err := svc.Release(t.Context(), captured); !errors.Is(err, wallet.ErrHoldSettled) {
		t.Errorf("release after capture: err = %v, want %v", err, wallet.ErrHoldSettled)
	}

	released := uuid.New()
	if _, err := svc.Hold(t.Context(), released, alice, usd(200)); err != nil {
		t.Fatalf("hold: %v", err)
	}
	for i := range 2 {
		if _, err := svc.Release(t.Context(), released); err != nil {
			t.Fatalf("release %d: %v", i+1, err)
		}
	}
	if _, err := svc.Capture(t.Context(), released, bob); !errors.Is(err, wallet.ErrHoldSettled) {
		t.Errorf("capture after release: err = %v, want %v", err, wallet.ErrHoldSettled)
	}

	// $3 moved once, $2 came back once.
	for w, want := range map[uuid.UUID]int64{alice: 700, bob: 300, carol: 0} {
		if got := balance(t, s, w); got != want {
			t.Errorf("balance of %s = %d, want %d", w, got, want)
		}
	}
}

func TestHoldRules(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	s := wallet.NewStore(pool)
	svc := wallet.NewService(s)
	alice, bob := newWallet(t, svc, 1000), newWallet(t, svc, 0)
	euros, err := svc.CreateWallet(t.Context(), uuid.NewString(), "EUR")
	if err != nil {
		t.Fatalf("create wallet: %v", err)
	}
	frozen := newWallet(t, svc, 1000)
	freeze(t, pool, frozen)

	hold := func(w uuid.UUID, amount wallet.Money) error {
		_, err := svc.Hold(t.Context(), uuid.New(), w, amount)
		return err
	}
	var invalid *apperr.ValidationError
	if err := hold(alice, usd(5000)); !errors.Is(err, wallet.ErrInsufficientFunds) {
		t.Errorf("more than the balance: err = %v, want %v", err, wallet.ErrInsufficientFunds)
	}
	if err := hold(alice, wallet.Money{Amount: 100, Currency: "EUR"}); !errors.As(err, &invalid) {
		t.Errorf("another currency: err = %v, want a validation error", err)
	}
	if err := hold(alice, usd(0)); !errors.As(err, &invalid) {
		t.Errorf("zero: err = %v, want a validation error", err)
	}
	if err := hold(frozen, usd(100)); !errors.Is(err, wallet.ErrWalletFrozen) {
		t.Errorf("from a frozen wallet: err = %v, want %v", err, wallet.ErrWalletFrozen)
	}
	if err := hold(uuid.New(), usd(100)); !errors.Is(err, wallet.ErrWalletNotFound) {
		t.Errorf("from no wallet: err = %v, want %v", err, wallet.ErrWalletNotFound)
	}

	// A capture that's refused leaves the hold held: the saga releases it.
	id := uuid.New()
	if _, err := svc.Hold(t.Context(), id, alice, usd(300)); err != nil {
		t.Fatalf("hold: %v", err)
	}
	if _, err := svc.Capture(t.Context(), id, euros.ID); !errors.Is(err, wallet.ErrCurrencyMismatch) {
		t.Errorf("into a euro wallet: err = %v, want %v", err, wallet.ErrCurrencyMismatch)
	}
	if _, err := svc.Capture(t.Context(), id, frozen); !errors.Is(err, wallet.ErrWalletFrozen) {
		t.Errorf("into a frozen wallet: err = %v, want %v", err, wallet.ErrWalletFrozen)
	}
	if _, err := svc.Capture(t.Context(), id, uuid.New()); !errors.Is(err, wallet.ErrWalletNotFound) {
		t.Errorf("into no wallet: err = %v, want %v", err, wallet.ErrWalletNotFound)
	}
	if _, err := svc.Capture(t.Context(), uuid.New(), bob); !errors.Is(err, wallet.ErrHoldNotFound) {
		t.Errorf("no such hold: err = %v, want %v", err, wallet.ErrHoldNotFound)
	}
	if got := balance(t, s, alice); got != 700 {
		t.Errorf("alice's balance = %d, want 700: still held", got)
	}

	// A release always works, even into a wallet frozen since the hold.
	id = uuid.New()
	sender := newWallet(t, svc, 1000)
	if _, err := svc.Hold(t.Context(), id, sender, usd(400)); err != nil {
		t.Fatalf("hold: %v", err)
	}
	freeze(t, pool, sender)
	if _, err := svc.Release(t.Context(), id); err != nil {
		t.Errorf("release into a frozen wallet: %v", err)
	}
	if got := balance(t, s, sender); got != 1000 {
		t.Errorf("sender's balance = %d, want 1000: given back", got)
	}
}

func TestCaptureRacesRelease(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	svc := wallet.NewService(s)
	alice, bob := newWallet(t, svc, 10_000), newWallet(t, svc, 0)
	// Twenty holds of $1, each captured and released at the same moment: a
	// saga's late capture against its own timeout's release.
	const n = 20
	for range n {
		id := uuid.New()
		if _, err := svc.Hold(t.Context(), id, alice, usd(100)); err != nil {
			t.Fatalf("hold: %v", err)
		}
		capture := make(chan bool, 2)
		capture <- true
		capture <- false
		errs := concurrently(2, func() error {
			var err error
			if <-capture {
				_, err = svc.Capture(t.Context(), id, bob)
			} else {
				_, err = svc.Release(t.Context(), id)
			}
			return err
		})
		won := 0
		for _, err := range errs {
			switch {
			case err == nil:
				won++
			case !errors.Is(err, wallet.ErrHoldSettled):
				t.Fatalf("settle: %v", err)
			}
		}
		if won != 1 {
			t.Fatalf("%d of capture and release won, want exactly 1", won)
		}
	}
	// Each dollar went one way or the other, never both.
	a, b := balance(t, s, alice), balance(t, s, bob)
	if a+b != 10_000 || b%100 != 0 {
		t.Errorf("alice %d + bob %d, want 10000 between them, in whole holds", a, b)
	}
	t.Logf("%d captured, %d released", b/100, n-b/100)
}

func TestConcurrentHoldsConserveMoney(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	svc := wallet.NewService(s)
	// Four wallets with $100 each.
	const start = 10_000
	wallets := make([]uuid.UUID, 4)
	for i := range wallets {
		wallets[i] = newWallet(t, svc, start)
	}
	// 200 payments of up to $10, the saga's way, between two random wallets,
	// all at once: a hold, then a capture, or now and then a release.
	errs := concurrently(200, func() error {
		i, j := rand.IntN(4), rand.IntN(3)
		if j >= i {
			j++ // any wallet but i
		}
		id := uuid.New()
		if _, err := svc.Hold(t.Context(), id, wallets[i], usd(rand.Int64N(1000)+1)); err != nil {
			return err
		}
		var err error
		if rand.IntN(5) == 0 {
			_, err = svc.Release(t.Context(), id)
		} else {
			_, err = svc.Capture(t.Context(), id, wallets[j])
		}
		return err
	})
	ok, refused := tally(t, errs)
	t.Logf("%d payments went through, %d refused for insufficient funds", ok, refused)
	// Money moved around, but none was created or lost, and no wallet went
	// negative. newPool's cleanup checks the books, and the holds account.
	var total int64
	for _, w := range wallets {
		b := balance(t, s, w)
		if b < 0 {
			t.Errorf("wallet %s has a negative balance: %d", w, b)
		}
		total += b
	}
	if total != 4*start {
		t.Errorf("total = %d, want %d", total, 4*start)
	}
}

func TestCaptureEventCommitsWithTheMoney(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	svc := wallet.NewService(wallet.NewStore(pool))
	alice, bob := newWallet(t, svc, 1000), newWallet(t, svc, 0)
	hold := func(amount int64) uuid.UUID {
		t.Helper()
		id := uuid.New()
		if _, err := svc.Hold(t.Context(), id, alice, usd(amount)); err != nil {
			t.Fatalf("hold: %v", err)
		}
		return id
	}

	// A capture that commits.
	if _, err := svc.Capture(t.Context(), hold(300), bob); err != nil {
		t.Fatalf("capture: %v", err)
	}
	// A release: nothing was paid to anyone.
	if _, err := svc.Release(t.Context(), hold(100)); err != nil {
		t.Fatalf("release: %v", err)
	}
	// And a capture that works, in a transaction that then rolls back.
	id := hold(200)
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := svc.WithTx(tx).Capture(t.Context(), id, bob); err != nil {
		t.Fatalf("capture in tx: %v", err)
	}
	tx.Rollback(t.Context())
	if _, err := svc.Release(t.Context(), id); err != nil {
		t.Fatalf("release after the rollback: %v", err)
	}

	evts := outboxEvents(t, pool, alice)
	types := make([]string, len(evts))
	for i, e := range evts {
		types[i] = e.Type
	}
	want := []string{walletevents.WalletCreated, walletevents.DepositCompleted, walletevents.TransferCompleted}
	if !slices.Equal(types, want) {
		t.Fatalf("events = %v, want %v", types, want)
	}
	var tr walletevents.Transfer
	if err := json.Unmarshal(evts[2].Data, &tr); err != nil {
		t.Fatalf("decode transfer: %v", err)
	}
	if tr.Amount != 300 || tr.From.ID != alice || tr.To.ID != bob {
		t.Errorf("transfer event = %+v, want $3 from alice to bob", tr)
	}
}

func TestCaptureSeesAFreeze(t *testing.T) {
	t.Parallel()
	pool := newPool(t)
	s := wallet.NewStore(pool)
	svc := wallet.NewService(s)
	alice, bob := newWallet(t, svc, 1000), newWallet(t, svc, 0)
	id := uuid.New()
	if _, err := svc.Hold(t.Context(), id, alice, usd(300)); err != nil {
		t.Fatalf("hold: %v", err)
	}
	// Capture reads the receiver before its transaction: here, bob is read,
	// then frozen, then paid with what was read.
	read, err := svc.Wallet(t.Context(), bob)
	if err != nil {
		t.Fatalf("wallet: %v", err)
	}
	freeze(t, pool, bob)
	if _, err := s.SettleHold(t.Context(), id, &read); !errors.Is(err, wallet.ErrWalletFrozen) {
		t.Errorf("capture into a wallet frozen since it was read: err = %v, want %v", err, wallet.ErrWalletFrozen)
	}
	if got := balance(t, s, bob); got != 0 {
		t.Errorf("bob's balance = %d, want 0: frozen, so not paid", got)
	}
}

// The transfer service names the user it holds money for. The wallet holds
// it only if that user owns the wallet: it trusts the transfer service to
// name the right user (mTLS), but not to name the right wallet.
func TestHoldNeedsTheOwner(t *testing.T) {
	t.Parallel()
	svc := wallet.NewService(newStore(t))
	alice := newWallet(t, svc, 1000)
	w, err := svc.Wallet(t.Context(), alice)
	if err != nil {
		t.Fatalf("wallet: %v", err)
	}
	holds := wallet.NewHoldServer(svc)
	hold := func(owner uuid.UUID) error {
		_, err := holds.Hold(t.Context(), &walletv1.HoldRequest{
			HoldId: uuid.NewString(), OwnerId: owner.String(), WalletId: alice.String(),
			Amount: &walletv1.Money{AmountMinor: 1000, Currency: "USD"},
		})
		return err
	}
	if err := hold(uuid.New()); !errors.Is(err, wallet.ErrWalletNotFound) {
		t.Fatalf("hold for someone else: err = %v, want %v", err, wallet.ErrWalletNotFound)
	}
	// Nothing was held: the owner can still hold all of it.
	if err := hold(*w.OwnerID); err != nil {
		t.Errorf("hold for the owner: %v", err)
	}
}
