# Transfer state machine

```mermaid
stateDiagram-v2
    direction LR
    [*] --> pending
    pending --> funds_held : Allow · Hold ✓
    pending --> in_review : Review · Hold ✓
    pending --> failed : Deny · Hold ✕
    in_review --> funds_held : Approve
    in_review --> compensating : Reject · Timed out
    funds_held --> completed : Capture ✓
    funds_held --> compensating : Capture ✕
    compensating --> reversed : Release ✓
    completed --> [*]
    failed --> [*]
    reversed --> [*]
```

| State | Means |
|---|---|
| `pending` | risk looks at it |
| `in_review` | held, waiting for a person |
| `funds_held` | the money is in a hold |
| `completed` | the receiver has it · final |
| `compensating` | giving the hold back |
| `failed` | nothing moved · final |
| `reversed` | the sender has it back · final |

The money is held while a transfer waits for review, so the sender can't spend it twice.
A rejection or a timeout uses the compensation we already have: release the hold.

## Risk rules

Risk looks at a transfer in `pending`. Any `deny` fails it; otherwise any `review` sends it to `in_review`; otherwise it's allowed.

| Reason | When | Decision | The pattern |
|---|---|---|---|
| `receiver_frozen` | the receiving wallet is frozen | deny | compliance said no |
| `velocity_count` | a sixth transfer in ten minutes | deny | a script, or a stolen account, draining it |
| `velocity_amount` | over $2,000 in a day | review | a lot of money, in small pieces |
| `velocity_unknown` | Redis didn't answer | review | we can't tell, so a person looks |
| `large_amount` | $1,000 or more, at once | review | the loss would hurt |
| `new_wallet` | over $250, to a wallet opened today | review | a money mule's fresh account |
| `new_recipient` | over $250, to someone never paid before | review | a taken-over account paying its new owner |
