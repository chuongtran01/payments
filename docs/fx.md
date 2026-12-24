# Currency conversion

A user with wallets in two currencies moves money between them in two steps: ask for a **quote**, then **convert** it.

```mermaid
sequenceDiagram
    participant U as user
    participant W as wallet
    U->>W: POST /v1/fx/quotes {from, to, sell_amount | buy_amount}
    W-->>U: quote: sell, buy, fee, rate, expires_at
    U->>W: POST /v1/fx/conversions {quote_id} + Idempotency-Key
    W-->>U: 201, the quote with its transaction_id
```

Both routes live in the wallet service. Only users call them, so the gateway proxies them as REST.

## Money is never a float

- A `Rate` (`internal/fx`) is an `int64` of ten-billionths: `0.9215` is `9_215_000_000`. It travels as a JSON string.
- Amounts are minor units: cents, or whole yen. Each currency's exponent (USD 2, JPY 0) is part of the conversion.
- `fx.Convert` multiplies before it divides, in `math/big`, and rounds once at the end.

## A quote

Set **one** of the amounts:

| You set | It works out | Rounding |
|---|---|---|
| `sell_amount`: "convert my $100" | what you get | down |
| `buy_amount`: "I need €50" | what it costs | up |

Either way, the fraction of a cent stays with us. The fee is `WALLET_FX_FEE_BPS` basis points of the sell amount, rounded up, on top of it. A quote moves no money. It's a promise, saved in `fx_quotes` and kept for `WALLET_FX_QUOTE_TTL` (30s by default). It expires by the database's clock.

Rates come from an `fx.Provider`. Today that's `DevRates`: a fixed table embedded from `internal/fx/devrates.json`.

## A conversion

In one database transaction:

1. `LockQuote` locks the quote row. It must be the caller's, unused and unexpired.
2. Both wallets are locked, lowest ID first, as transfers do.
3. The sell wallet must hold the sell amount plus the fee.
4. Post the transaction, then `UseQuote` records it on the quote. A `conversion.completed` event goes to the outbox.

Selling $100 for €92.15, with a 50 cent fee:

| Account | Debit | Credit |
|---|---|---|
| your USD wallet | $100.00 | |
| house `fx` USD | | $100.00 |
| house `fx` EUR | €92.15 | |
| your EUR wallet | | €92.15 |
| your USD wallet | $0.50 | |
| house `fx_fees` USD | | $0.50 |

Each currency balances on its own, which is what the ledger's balance trigger checks. Two entries, dollars out and euros in, would be refused. The `fx` balances are the house's position: a negative `fx` EUR means we've paid out euros we never took in.

## Refusals

| Case | Response |
|---|---|
| quote already used | `422 quote_used` |
| quote expired | `422 quote_expired` |
| someone else's quote, or no such quote | `404 not_found` |
| not enough money | `422 insufficient_funds` |
| no wallet in the buy or sell currency | `422 wallet_required` |
| bad request (both amounts, same currency, unknown currency, too small) | `422 invalid_input` |

The quote row lock stops a quote being spent twice. The idempotency key covers a lost response: a retry with the same key replays the original `201`, not `quote_used`.

## Not done yet

- Real rates from a provider, with a spread.
- Treasury: nothing rebalances the house's `fx` positions.
- Fetching a quote by ID.

Try it with `api/fx.http`.
