# Energy rental

A USDT transfer needs about 64,285 energy, or 130,285 if the recipient holds no USDT. Without `ENERGY_DELEGATION_MODE` tron-shkeeper burns TRX for it, 100 sun per energy: about 6.43 or 13.03 TRX for each sweep and payout.

With energy rental tron-shkeeper buys that energy for one hour right before the transfer. Nothing has to be staked.

## Settings

Off by default. Setting the API key turns it on.

| Variable | Default | |
|---|---|---|
| `ENERGY_RENTAL_API_KEY` | not set | API key of the rental service. Orders are paid from the TRX balance of its account |
| `ENERGY_RENTAL_API_URL` | `https://apiv2.tronergy.io/api` | Base URL of the rental API |
| `ENERGY_RENTAL_TIMEOUT` | `40` | Seconds from the price request until the energy must be on the account |
| `ENERGY_RENTAL_BANDWIDTH_TOPUP` | `0.4` | TRX sent to a one-time account that has no free bandwidth left |

In the Helm chart:

```yaml
tron_shkeeper:
  extraEnv:
    ENERGY_RENTAL_API_KEY: "omk_..."
```

Rental works on mainnet only and is ignored in `ENERGY_DELEGATION_MODE`.

## What happens before a transfer

1. The node simulates the transfer and returns the energy it needs. If it would revert, nothing is ordered.
2. If the account already has that energy, nothing is ordered.
3. The rental price is locked and compared with burning TRX at the current network price. The cheaper way is used. Without a locked price nothing is ordered.
4. The energy is ordered. A new one-time account is activated by the order, and the price includes this.
5. The transfer continues when the energy is visible on chain.

A sweep then sends no TRX to the one-time account, or `ENERGY_RENTAL_BANDWIDTH_TOPUP` if it has no free bandwidth.

## If the rental service doesn't answer

The transfer is sent as before and burns TRX, at the latest after about `ENERGY_RENTAL_TIMEOUT` seconds. After such a wait nothing is rented for 5 minutes. So keep TRX on the fee-deposit account: the checks for `TX_FEE` and `INTERNAL_TX_FEE` haven't changed.

- Rental happens before the token transfer is built. It never sends, repeats or cancels a transfer.
- An unclear answer is repeated with the same idempotency key, so the energy isn't bought twice. Sweeps of the same balance keep their key for the clock hour, also after a restart.
- Energy that arrives after the timeout is paid for as well, on top of the burned TRX. It stays on the account for an hour, and the next transfer from it uses it.

With `CONCURRENT_MAX_WORKERS` above 1 every payout orders its own energy.
