"""
Rents energy for a TRC20 transfer instead of burning TRX for it.

Rental never decides if a transfer happens. rent_energy() returns True only when
the energy is visible on chain. In every other case it returns False, and the
caller sends the transfer the usual way, burning TRX.
"""

import json
import queue
import threading
import time
import uuid
from decimal import Decimal

import requests
import tronpy.exceptions
from tronpy import Tron
from tronpy.abi import trx_abi

from .config import config
from .logging import logger
from .schemas import TronNetwork

MIN_ORDER_ENERGY = 32_000
RENTAL_DURATION_SECONDS = 3600
SUN_PER_TRX = 1_000_000
REQUEST_TIMEOUT = 10
POLL_INTERVAL = 2
PAUSE_AFTER_TIMEOUT = 300
MAX_ANSWER_BYTES = 65_536


_paused_until = 0.0


class RentalUnavailable(Exception):
    pass


class RentalTimeout(RentalUnavailable):
    pass


def is_enabled() -> bool:
    return (
        config.ENERGY_RENTAL_API_KEY is not None
        and bool(config.ENERGY_RENTAL_API_KEY.get_secret_value())
        and not config.ENERGY_DELEGATION_MODE
        and config.TRON_NETWORK is TronNetwork.mainnet
    )


def sweep_order_key(address: str, symbol: str, token_balance: int) -> str:
    """
    Same key for repeated sweeps of the same balance within an hour, so that a
    retried or restarted task finds its first order and doesn't pay twice.
    """
    hour = int(time.time() // RENTAL_DURATION_SECONDS)
    return str(
        uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"tron-shkeeper:sweep:{address}:{symbol}:{token_balance}:{hour}",
        )
    )


def rent_energy(
    tron_client: Tron,
    src: str,
    dst: str,
    contract_address: str,
    raw_amount: int,
    order_key: str | None = None,
    reuse_available: bool = True,
) -> bool:
    """
    Makes sure that src has enough energy to transfer raw_amount of a TRC20 token
    to dst. Returns True when the energy is on chain, False to burn TRX instead.

    reuse_available=False orders energy for this transfer even if src has some,
    because a parallel transfer from the same account may be about to use it.
    """
    if not is_enabled():
        return False
    try:
        return _rent_energy(
            tron_client,
            src,
            dst,
            contract_address,
            raw_amount,
            order_key or str(uuid.uuid4()),
            reuse_available,
        )
    except RentalTimeout as e:
        # Otherwise each payout of a long list would wait, and maybe pay, again
        global _paused_until
        _paused_until = time.monotonic() + PAUSE_AFTER_TIMEOUT
        logger.warning(
            f"Energy rental for {src} failed, burning TRX instead: {e}. "
            f"Not renting for {PAUSE_AFTER_TIMEOUT} seconds"
        )
        return False
    except Exception as e:
        logger.warning(f"Energy rental for {src} failed, burning TRX instead: {e}")
        return False


def _rent_energy(
    tron_client, src, dst, contract_address, raw_amount, order_key, reuse_available
) -> bool:
    deadline = time.monotonic() + config.ENERGY_RENTAL_TIMEOUT
    energy_needed = _simulate_transfer(
        tron_client, src, dst, contract_address, raw_amount
    )
    is_active, available = _available_energy(tron_client, src)
    if reuse_available and available >= energy_needed:
        logger.info(f"{src} has {available} of {energy_needed} energy, not renting")
        return True

    if time.monotonic() < _paused_until:
        raise RentalUnavailable("paused after a timeout")

    missing = energy_needed - available if reuse_available else energy_needed
    order_energy = max(missing, MIN_ORDER_ENERGY)

    payload = {"target_address": src, "energy_amount": order_energy}
    quote = _request(
        "POST",
        "/chain_relayers/portal/estimate",
        deadline,
        {"chain": "tron", "mode": "delegate_energy", "payload": payload},
    )
    price = Decimal(str(quote["estimatedCostNative"]))
    if quote.get("unit", "TRX") != "TRX" or not price.is_finite() or price <= 0:
        raise RentalUnavailable("the price is not usable")
    # Without a price lock the order costs what the energy costs when it is bought
    if not quote.get("quoteId"):
        raise RentalUnavailable("the price is not locked")
    # The price includes activation if src is not on chain yet. Burning TRX
    # needs an activation too, so only the energy itself is compared.
    activation = Decimal(0) if is_active else Decimal("1.1")
    burn_cost = missing * _energy_fee(tron_client) / Decimal(SUN_PER_TRX) + activation
    if price >= burn_cost:
        logger.info(f"Renting costs {price} TRX, burning {burn_cost} TRX. Not renting")
        return False

    order = {
        "chain": "tron",
        "mode": "delegate_energy",
        "payload": {**payload, "duration_seconds": RENTAL_DURATION_SECONDS},
        "idempotencyKey": order_key,
        "quoteId": quote["quoteId"],
    }
    if deadline - time.monotonic() < config.ENERGY_RENTAL_TIMEOUT / 2:
        raise RentalTimeout("too little time left to wait for an order")
    operation = _request("POST", "/chain_relayers/portal/execute", deadline, order)
    operation_id = operation["operationId"]
    logger.info(f"Renting {order_energy} energy for {src}, order {operation_id}")

    status = operation["status"]
    # A repeated key returns the first order. Its energy may be used up already
    repeated = status == "completed"
    if repeated:
        deadline = min(deadline, time.monotonic() + 5 * POLL_INTERVAL)
    # Energy that a parallel transfer may use counts only when the order is completed
    reserved = 0 if reuse_available else available
    while True:
        _, on_chain = _available_energy(tron_client, src)
        if on_chain >= energy_needed + (0 if status == "completed" else reserved):
            logger.info(f"{src} has {on_chain} energy, order {operation_id}")
            return True
        if status in ("failed", "voided", "expired"):
            raise RentalUnavailable(f"order {operation_id} is {status}")
        try:
            _sleep(deadline)
        except RentalTimeout:
            if repeated:
                raise RentalUnavailable(f"order {operation_id} is used up") from None
            raise
        if status != "completed":
            status = _order_status(operation_id, deadline) or status


def _order_status(operation_id, deadline) -> str | None:
    """
    The order is paid for, so an unanswered question about it doesn't end the wait:
    the energy can still arrive, and the node shows it.
    """
    try:
        answer = _request(
            "GET",
            f"/chain_relayers/portal/operations/{operation_id}",
            deadline,
            repeat=False,
        )
        return answer["operation"]["status"]
    except (RentalUnavailable, KeyError, TypeError) as e:
        logger.info(f"Status of order {operation_id} is unknown: {e}")
        return None


def _simulate_transfer(tron_client, src, dst, contract_address, raw_amount) -> int:
    result = tron_client.provider.make_request(
        "wallet/triggerconstantcontract",
        {
            "owner_address": src,
            "contract_address": contract_address,
            "function_selector": "transfer(address,uint256)",
            "parameter": trx_abi.encode_single(
                "(address,uint256)", (dst, raw_amount)
            ).hex(),
            "visible": True,
        },
    )
    energy = int(result.get("energy_used", 0))
    ret = result.get("transaction", {}).get("ret", [{}])[0].get("ret")
    if not result.get("result", {}).get("result") or ret == "FAILED" or not energy:
        raise RentalUnavailable("the node can't simulate the transfer")
    return energy


def _available_energy(tron_client, address) -> tuple[bool, int]:
    try:
        resource = tron_client.get_account_resource(address)
    except tronpy.exceptions.AddressNotFound:
        return False, 0
    return True, max(resource.get("EnergyLimit", 0) - resource.get("EnergyUsed", 0), 0)


def _energy_fee(tron_client) -> int:
    parameters = tron_client.provider.make_request("wallet/getchainparameters")
    for parameter in parameters["chainParameter"]:
        if parameter["key"] == "getEnergyFee":
            return parameter["value"]
    raise RentalUnavailable("the node doesn't return getEnergyFee")


def _request(method, path, deadline, body=None, repeat=True) -> dict:
    """
    Repeats a request without a clear answer until the deadline. An order keeps
    its idempotency key, so repeating it can't buy the energy twice.
    """
    while True:
        error = None
        try:
            status_code, content = _send(
                method,
                path,
                body,
                min(REQUEST_TIMEOUT, max(deadline - time.monotonic(), 0.1)),
            )
            if status_code in (200, 202):
                return json.loads(content)
            error = f"HTTP {status_code} {_error_code(content)}"
            if status_code != 429 and status_code < 500:
                raise RentalUnavailable(error)
        except (requests.RequestException, ValueError) as e:
            error = type(e).__name__
        if not repeat:
            raise RentalUnavailable(error)
        logger.info(f"Energy rental {path}: {error}, repeating")
        try:
            _sleep(deadline)
        except RentalUnavailable:
            raise RentalTimeout(f"no answer in time, last error: {error}") from None


def _send(method, path, body, timeout) -> tuple[int, bytes]:
    """
    The timeout of requests covers one read, so an answer that arrives byte by byte
    could hold a payout for hours. The thread makes it a limit for the whole request.
    """
    answers = queue.Queue()
    give_up_at = time.monotonic() + timeout

    def run():
        try:
            with requests.request(
                method,
                f"{config.ENERGY_RENTAL_API_URL.rstrip('/')}{path}",
                headers={
                    "x-api-key": config.ENERGY_RENTAL_API_KEY.get_secret_value(),
                    "User-Agent": "tron-shkeeper",
                },
                json=body,
                timeout=timeout,
                allow_redirects=False,
                stream=True,
            ) as response:
                content = bytearray()
                # Byte by byte, so that a slow answer can't outlive give_up_at
                for byte in response.iter_content(1):
                    content += byte
                    if len(content) > MAX_ANSWER_BYTES:
                        raise ValueError("the answer is too long")
                    if time.monotonic() > give_up_at:
                        raise requests.Timeout()
                answers.put((response.status_code, bytes(content)))
        except Exception as e:
            answers.put(e)

    threading.Thread(target=run, daemon=True).start()
    try:
        answer = answers.get(timeout=timeout)
    except queue.Empty:
        raise requests.Timeout() from None
    if isinstance(answer, Exception):
        raise answer
    return answer


def _error_code(content) -> str:
    try:
        body = json.loads(content)
        return str(body.get("code") or body.get("error") or "")[:100]
    except (ValueError, AttributeError):
        return ""


def _sleep(deadline):
    if time.monotonic() + POLL_INTERVAL >= deadline:
        raise RentalTimeout("the energy didn't arrive in time")
    time.sleep(POLL_INTERVAL)
