package risk

import "time"

type Decision int

const (
	Allow  Decision = iota // go ahead
	Review                 // hold and let a human look
	Deny                   // refuse
)

func (d Decision) String() string {
	return [...]string{"allow", "review", "deny"}[d]
}

type Signals struct {
	Amount         int64         // in US cents, whatever the currency
	Recent         Recent        // sender's recent transfers, this one included
	RecentUnknown  bool          // Redis didn't answer
	ReceiverFrozen bool          // receiving wallet can't be paid
	ReceiverAge    time.Duration // since the receiving wallet was opened
	PaidBefore     bool          // sender has paid this wallet before
}

type Rule interface {
	Evaluate(s Signals) (Decision, string)
}

type Check struct {
	Name     string // reason it gives: stable, so we can count it
	Decision Decision
	Match    func(s Signals) bool
}

func (c Check) Evaluate(s Signals) (Decision, string) {
	if c.Match(s) {
		return c.Decision, c.Name
	}
	return Allow, ""
}

// Engine's answer: Strongest decision any rule asked for, any every reason, in the order the rules ran
type Assessment struct {
	Decision Decision
	Reasons  []string
}

type Engine struct {
	rules []Rule
}

func NewEngine(r ...Rule) *Engine {
	return &Engine{rules: r}
}

func (e *Engine) Evaluate(s Signals) Assessment {
	var a Assessment
	for _, r := range e.rules {
		if d, reason := r.Evaluate(s); d != Allow {
			a.Decision = max(a.Decision, d)
			a.Reasons = append(a.Reasons, reason)
		}
	}
	return a
}
