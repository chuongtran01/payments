package risk

import "time"

type Limits struct {
	MaxCount       int
	CountWindow    time.Duration
	MaxAmount      int64
	AmountWindow   time.Duration
	ReviewAbove    int64 // one transfer this big needs a review
	FirstTimeAbove int64 // the most a new wallet, or a new recipient, geets without one
	NewWalletAge   time.Duration
}

// Rules returns our rules, in the order they run, with thresholds from l.
func Rules(l Limits) []Rule {
	return []Rule{
		Check{"receiver_frozen", Deny, func(s Signals) bool { return s.ReceiverFrozen }},
		Check{"velocity_count", Deny, func(s Signals) bool { return s.Recent.Count > l.MaxCount }},
		Check{"velocity_amount", Review, func(s Signals) bool { return s.Recent.Amount > l.MaxAmount }},
		Check{"velocity_unknown", Review, func(s Signals) bool { return s.RecentUnknown }},
		Check{"large_amount", Review, func(s Signals) bool { return s.Amount >= l.ReviewAbove }},
		Check{"new_wallet", Review, func(s Signals) bool {
			return s.ReceiverAge < l.NewWalletAge && s.Amount > l.FirstTimeAbove
		}},
		Check{"new_recipient", Review, func(s Signals) bool {
			return !s.PaidBefore && s.Amount > l.FirstTimeAbove
		}},
	}
}
