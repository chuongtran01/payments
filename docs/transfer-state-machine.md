# Transfer state machine

```mermaid
stateDiagram-v2
    direction LR
    [*] --> pending
    pending --> funds_held : Hold ✓
    pending --> failed : Hold ✕
    funds_held --> completed : Capture ✓
    funds_held --> compensating : Capture ✕
    compensating --> reversed : Release ✓
    completed --> [*]
    failed --> [*]
    reversed --> [*]
```
