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
