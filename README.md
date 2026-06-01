# FinTS Own

Custom Home Assistant sensor integration for reading German bank account balances via FinTS/HBCI using `python-fints`.

This integration creates one main sensor per configured FinTS user and dynamically creates child sensors for all SEPA accounts returned by the bank.

## Features

- Multiple FinTS users
- Automatic SEPA account discovery per user
- One main total-balance sensor per user
- One child balance sensor per discovered SEPA account
- Persistent FinTS client state / system ID
- pushTAN / decoupled SCA support
- Optional transaction retrieval
- Transaction retrieval can be disabled with `transaction_days: 0`
- Child account sensors do not poll the bank directly
- Updating the main user sensor updates all child account sensors

## Not included

This integration intentionally does not currently support:

- Credit card accounts
- `get_information()` / UPD account discovery
- Depot / holdings accounts
- Long-term transaction storage
- Backfilling Home Assistant recorder history
- Config flow UI setup

Only SEPA accounts returned by `get_sepa_accounts()` are used.

## Installation

Copy the integration folder to your Home Assistant configuration directory:

```text
/config/custom_components/fints_own/
