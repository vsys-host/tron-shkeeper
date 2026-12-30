import json
import socket
import threading
import time
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import MagicMock

import pytest
import tronpy.exceptions
from pydantic import SecretStr
from tronpy.keys import PrivateKey

from app import energy_rental, tasks, wallet
from app.schemas import TronNetwork, TronSymbol

ONETIME = "TJRabPrwbZy45sbavfcjinPJC18kjpRTv8"
MAIN = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
USDT = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
ESTIMATE = "/chain_relayers/portal/estimate"
EXECUTE = "/chain_relayers/portal/execute"
OPERATION = "/chain_relayers/portal/operations/"


class RentalApi:
    """A real HTTP server that delivers an order once per idempotency key."""

    def __init__(self, chain):
        self.chain = chain
        self.requests = []
        self.orders = {}
        self.price = "1.45"
        self.quote = {"unit": "TRX", "quoteId": "quote"}
        self.final_status = "completed"
        self.delivers = True
        # path prefix -> list of answers to give before the normal one:
        # an HTTP status, "hang", or "lost" (order accepted, answer cut off)
        self.faults = {}
        api = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def handle_request(self):
                size = int(self.headers.get("content-length") or 0)
                body = json.loads(self.rfile.read(size)) if size else None
                api.requests.append((self.path, body, self.headers.get("x-api-key")))
                fault = None
                for prefix, faults in api.faults.items():
                    if self.path.startswith(prefix) and faults:
                        fault = faults.pop(0)
                if fault == "hang":
                    time.sleep(0.5)
                    return
                if isinstance(fault, int):
                    return self.answer(fault, {"ok": False, "error": "FAULT"})
                answer = api.handle(self.path, body)
                if fault != "lost":
                    self.answer(200, answer)

            do_GET = do_POST = handle_request

            def answer(self, status, body):
                data = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def handle(self, path, body):
        if path == ESTIMATE:
            return {"ok": True, "estimatedCostNative": self.price, **self.quote}
        if path == EXECUTE:
            key = body["idempotencyKey"]
            if key not in self.orders:
                self.orders[key] = body
                if self.delivers:
                    self.chain.active = True
                    self.chain.energy += body["payload"]["energy_amount"]
            return {"ok": True, "operationId": key, "status": "pending"}
        return {"ok": True, "operation": {"status": self.final_status}}

    def paths(self):
        return [path for path, _, _ in self.requests]


class Chain:
    """The part of a tronpy client that the rental and the transfers use."""

    def __init__(self):
        self.energy = 0
        self.active = True
        self.energy_used = 64_285
        self.reverts = False
        self.free_bandwidth = 600
        self.main_trx = Decimal(100)
        self.trx_sent = []
        self.trc20_sent = []
        self.provider = MagicMock()
        self.provider.make_request.side_effect = self.make_request
        self.trx = MagicMock()
        self.trx.transfer.side_effect = self.send_trx
        self.contract = MagicMock()
        self.contract.functions.decimals.return_value = 6
        self.contract.functions.balanceOf.return_value = 25_000_000
        self.contract.functions.transfer.side_effect = self.send_trc20

    def make_request(self, path, params=None):
        if path == "wallet/getchainparameters":
            return {"chainParameter": [{"key": "getEnergyFee", "value": 100}]}
        assert path == "wallet/triggerconstantcontract"
        if self.reverts:
            return {
                "result": {"result": True},
                "energy_used": 3_000,
                "transaction": {"ret": [{"ret": "FAILED"}]},
            }
        return {
            "result": {"result": True},
            "energy_used": self.energy_used,
            "transaction": {"ret": [{}]},
        }

    def get_account_resource(self, address):
        if not self.active:
            raise tronpy.exceptions.AddressNotFound()
        return {"EnergyLimit": self.energy, "freeNetLimit": self.free_bandwidth}

    def get_account_balance(self, address):
        return self.main_trx

    def get_contract(self, address):
        return self.contract

    def send_trx(self, src, dst, sun):
        self.trx_sent.append(sun)
        return MagicMock()

    def send_trc20(self, dst, amount):
        self.trc20_sent.append((dst, amount))
        tx = MagicMock(_raw_data={"expiration": 0})
        tx.with_owner.return_value = tx
        tx.fee_limit.return_value = tx
        tx.build.return_value = tx
        tx.sign.return_value = tx
        tx.txid = "txid"
        tx.broadcast.return_value.wait.return_value = {"receipt": {"result": "SUCCESS"}}
        return tx


@pytest.fixture
def chain():
    return Chain()


@pytest.fixture
def api(chain, monkeypatch):
    api = RentalApi(chain)
    config = energy_rental.config
    monkeypatch.setattr(config, "ENERGY_RENTAL_API_KEY", SecretStr("secret-key"))
    monkeypatch.setattr(config, "ENERGY_RENTAL_API_URL", api.url)
    monkeypatch.setattr(config, "ENERGY_RENTAL_TIMEOUT", 1)
    monkeypatch.setattr(config, "ENERGY_DELEGATION_MODE", False)
    monkeypatch.setattr(config, "TRON_NETWORK", TronNetwork.mainnet)
    monkeypatch.setattr(energy_rental, "POLL_INTERVAL", 0.02)
    monkeypatch.setattr(energy_rental, "REQUEST_TIMEOUT", 0.2)
    monkeypatch.setattr(energy_rental, "_paused_until", 0.0, raising=False)
    yield api
    api.server.shutdown()
    api.server.server_close()


def rent(chain, **kwargs):
    return energy_rental.rent_energy(chain, ONETIME, MAIN, USDT, 25_000_000, **kwargs)


def test_rents_the_missing_energy(chain, api):
    assert rent(chain, order_key="key") is True

    assert api.orders["key"] == {
        "chain": "tron",
        "mode": "delegate_energy",
        "payload": {
            "target_address": ONETIME,
            "energy_amount": 64_285,
            "duration_seconds": 3600,
        },
        "idempotencyKey": "key",
        "quoteId": "quote",
    }
    assert {key for _, _, key in api.requests} == {"secret-key"}


def test_orders_at_least_the_minimum(chain, api):
    chain.energy = 60_000
    api.price = "0.2"
    assert rent(chain, order_key="key") is True
    assert api.orders["key"]["payload"]["energy_amount"] == 32_000


@pytest.mark.parametrize(
    "setting, value",
    [
        ("ENERGY_RENTAL_API_KEY", None),
        ("ENERGY_RENTAL_API_KEY", SecretStr("")),
        ("ENERGY_DELEGATION_MODE", True),
        ("TRON_NETWORK", TronNetwork.testnet),
    ],
)
def test_disabled_rental_calls_nothing(chain, api, monkeypatch, setting, value):
    monkeypatch.setattr(energy_rental.config, setting, value)
    assert rent(chain) is False
    assert api.requests == []
    chain.provider.make_request.assert_not_called()


def test_energy_already_on_the_account_is_used(chain, api):
    chain.energy = 64_285
    assert rent(chain) is True
    assert api.requests == []


def test_parallel_payout_does_not_count_on_existing_energy(chain, api):
    chain.energy = 64_285
    assert rent(chain, reuse_available=False) is True
    assert len(api.orders) == 1


def test_no_order_when_burning_is_cheaper(chain, api):
    api.price = "6.4285"
    assert rent(chain) is False
    assert api.orders == {}


def test_activation_in_the_price_does_not_prevent_a_rental(chain, api):
    chain.active = False
    api.price = "7"
    assert rent(chain) is True
    chain.active, chain.energy = False, 0
    api.price = "7.53"
    assert rent(chain) is False


def test_no_order_for_a_transfer_that_would_revert(chain, api):
    chain.reverts = True
    assert rent(chain) is False
    assert api.requests == []


@pytest.mark.parametrize("fault", [500, 503, 429, "hang", "lost"])
def test_unclear_answer_is_repeated_with_the_same_key(chain, api, fault):
    api.faults[EXECUTE] = [fault]
    assert rent(chain) is True
    sent = [body["idempotencyKey"] for path, body, _ in api.requests if path == EXECUTE]
    assert len(sent) == 2
    assert len(set(sent)) == 1
    assert len(api.orders) == 1


@pytest.mark.parametrize("status", [400, 401, 403, 409, 422])
def test_refused_order_is_not_repeated(chain, api, status):
    api.faults[EXECUTE] = [status]
    assert rent(chain) is False
    assert api.paths().count(EXECUTE) == 1


@pytest.mark.parametrize("path", [ESTIMATE, EXECUTE, OPERATION])
def test_service_down_ends_in_time(chain, api, path):
    api.delivers = False
    api.faults[path] = [500] * 1000
    started = time.monotonic()
    assert rent(chain) is False
    assert time.monotonic() - started < 2


def test_unreachable_service(chain, api, monkeypatch):
    monkeypatch.setattr(
        energy_rental.config, "ENERGY_RENTAL_API_URL", "http://127.0.0.1:1"
    )
    assert rent(chain) is False


@pytest.mark.parametrize("status", ["failed", "voided", "expired"])
def test_failed_order(chain, api, status):
    api.delivers = False
    api.final_status = status
    assert rent(chain) is False


def test_completed_order_without_energy_on_chain_is_not_trusted(chain, api):
    api.delivers = False
    assert rent(chain) is False


def test_api_key_is_not_logged(chain, api, monkeypatch):
    logger = MagicMock()
    monkeypatch.setattr(energy_rental, "logger", logger)
    api.faults[EXECUTE] = [500, 401]
    assert rent(chain) is False
    assert "secret-key" not in str(logger.mock_calls)
    assert "secret-key" not in repr(energy_rental.config)


def test_sweep_key_is_stable_within_an_hour(monkeypatch):
    monkeypatch.setattr(energy_rental.time, "time", lambda: 7200)
    key = energy_rental.sweep_order_key(ONETIME, "USDT", 5)
    monkeypatch.setattr(energy_rental.time, "time", lambda: 10799)
    assert energy_rental.sweep_order_key(ONETIME, "USDT", 5) == key
    assert energy_rental.sweep_order_key(ONETIME, "USDT", 6) != key
    monkeypatch.setattr(energy_rental.time, "time", lambda: 10800)
    assert energy_rental.sweep_order_key(ONETIME, "USDT", 5) != key


@pytest.mark.parametrize(
    "start", [b"content-length: 9999\r\n\r\n", b"x: "], ids=["body", "header"]
)
def test_answer_that_trickles_in_does_not_hold_the_payout(
    chain, api, monkeypatch, start
):
    server = socket.create_server(("127.0.0.1", 0))

    def trickle(connection):
        try:
            connection.recv(65_536)
            connection.sendall(b"HTTP/1.1 200 OK\r\n" + start)
            for _ in range(100):
                time.sleep(0.1)
                connection.sendall(b" ")
        except OSError:
            pass

    def serve():
        while True:
            try:
                connection, _ = server.accept()
            except OSError:
                return
            threading.Thread(target=trickle, args=(connection,), daemon=True).start()

    threading.Thread(target=serve, daemon=True).start()
    url = f"http://127.0.0.1:{server.getsockname()[1]}"
    monkeypatch.setattr(energy_rental.config, "ENERGY_RENTAL_API_URL", url)
    started = time.monotonic()
    assert rent(chain) is False
    assert time.monotonic() - started < 2
    server.close()


def test_answer_that_is_too_long_is_refused(chain, api):
    api.price = "1.45" + "0" * 100_000
    assert rent(chain) is False
    assert api.orders == {}


@pytest.mark.parametrize("quote", [{"unit": "TRX"}, {"unit": "TRX", "quoteId": None}])
def test_no_order_without_a_price_lock(chain, api, quote):
    api.quote = quote
    assert rent(chain) is False
    assert api.orders == {}


@pytest.mark.parametrize("price", ["-5", "0", "NaN", "Infinity", True, None, "1,45"])
def test_no_order_at_a_price_that_makes_no_sense(chain, api, price):
    api.price = price
    assert rent(chain) is False
    assert api.orders == {}


def test_no_order_when_the_price_is_not_in_trx(chain, api):
    api.quote = {"unit": "USD", "quoteId": "quote"}
    assert rent(chain) is False
    assert api.orders == {}


def test_no_order_when_there_is_no_time_left_to_wait_for_it(chain, api):
    api.faults[ESTIMATE] = ["hang"] * 3
    assert rent(chain) is False
    time.sleep(0.5)
    assert api.orders == {}


#
# Sweeps
#


@pytest.fixture
def sweep(chain, api, monkeypatch):
    private = PrivateKey(bytes.fromhex("11" * 32))
    monkeypatch.setattr(tasks.ConnectionManager, "client", lambda: chain)
    monkeypatch.setattr(
        tasks,
        "get_key",
        lambda type, pub=None, store_id=1: (private, pub or MAIN),
    )
    monkeypatch.setattr(tasks, "get_energy_delegator", lambda store_id: (private, MAIN))
    return lambda: tasks.transfer_trc20_from.run(ONETIME, TronSymbol.USDT)


def test_sweep_with_rented_energy_sends_no_trx(chain, api, sweep):
    sweep()
    assert len(api.orders) == 1
    assert chain.trx_sent == []
    assert chain.trc20_sent == [(MAIN, 25_000_000)]


def test_sweep_tops_up_bandwidth_only(chain, api, sweep):
    chain.free_bandwidth = 100
    sweep()
    assert chain.trx_sent == [400_000]
    assert chain.trc20_sent == [(MAIN, 25_000_000)]


@pytest.mark.parametrize("path", [ESTIMATE, EXECUTE, OPERATION])
def test_sweep_burns_trx_as_before_when_the_service_is_down(chain, api, sweep, path):
    api.delivers = False
    api.faults[path] = [500] * 1000
    sweep()
    assert chain.trx_sent == [40_000_000]
    assert chain.trc20_sent == [(MAIN, 25_000_000)]


@pytest.mark.parametrize("fault", [401, 404, 500, "hang"])
def test_sweep_uses_energy_that_arrived_when_the_order_status_is_unknown(
    chain, api, sweep, fault
):
    api.faults[OPERATION] = [fault] * 1000
    sweep()
    assert len(api.orders) == 1
    assert chain.trx_sent == []
    assert chain.trc20_sent == [(MAIN, 25_000_000)]


def test_unknown_order_status_does_not_end_the_wait(chain, api, monkeypatch):
    api.delivers = False
    api.faults[OPERATION] = [404, 401, 500]
    handle = api.handle

    def deliver_later(path, body):
        if path.startswith(OPERATION):
            chain.energy = 64_285
        return handle(path, body)

    monkeypatch.setattr(api, "handle", deliver_later)
    assert rent(chain) is True


def test_sweep_rents_nothing_when_the_main_account_is_empty(chain, api, sweep):
    chain.main_trx = Decimal("0.3")
    sweep()
    assert api.requests == []
    assert chain.trx_sent == []
    assert chain.trc20_sent == []


def test_repeated_sweep_orders_once(chain, api, sweep):
    chain.contract.functions.transfer.side_effect = RuntimeError("node is down")
    for _ in range(3):
        with pytest.raises(RuntimeError):
            sweep()
        chain.energy = 0
    assert len(api.orders) == 1


def test_sweep_that_ran_out_of_rented_energy_is_reported_and_repeated(
    chain, api, sweep
):
    def out_of_energy(dst, amount):
        tx = chain.send_trc20(dst, amount)
        chain.energy = 0
        receipt = {"receipt": {"result": "OUT_OF_ENERGY"}}
        tx.broadcast.return_value.wait.return_value = receipt
        return tx

    chain.contract.functions.transfer.side_effect = out_of_energy
    with pytest.raises(RuntimeError):
        sweep()
    chain.contract.functions.transfer.side_effect = chain.send_trc20
    sweep()
    assert len(api.orders) == 1
    assert chain.trx_sent == [40_000_000]


def test_sweep_without_the_module_sends_the_fee_as_configured(
    chain, api, sweep, monkeypatch
):
    monkeypatch.setattr(energy_rental.config, "ENERGY_RENTAL_API_KEY", None)
    monkeypatch.setattr(energy_rental.config, "INTERNAL_TX_FEE", Decimal(0))
    sweep()
    assert chain.trx_sent == [0]


#
# Payouts
#


@pytest.fixture
def payout(chain, api, monkeypatch):
    repository = MagicMock()
    repository.get_fee_deposit_key.return_value = {"public": MAIN, "private": "x"}
    monkeypatch.setattr(wallet, "KeyRepository", lambda store_id: repository)
    monkeypatch.setattr(wallet.ConnectionManager, "client", lambda: chain)
    monkeypatch.setattr(wallet.wallet_encryption, "decrypt", lambda key: "11" * 32)
    monkeypatch.setattr(wallet.Wallet, "CACHE", {"decimals": {}, "contracts": {}})
    return lambda: wallet.Wallet("USDT").transfer(ONETIME, Decimal("12.5"))


def test_payout_rents_for_the_sender(chain, api, payout):
    assert payout()["status"] == "success"
    (order,) = api.orders.values()
    assert order["payload"]["target_address"] == MAIN
    assert chain.trc20_sent == [(ONETIME, 12_500_000)]


@pytest.mark.parametrize("path", [ESTIMATE, EXECUTE, OPERATION])
@pytest.mark.parametrize("fault", [401, 500, "hang", "lost"])
def test_payout_is_sent_exactly_once_whatever_the_service_does(
    chain, api, payout, path, fault
):
    api.faults[path] = [fault] * 1000
    assert payout()["status"] == "success"
    assert chain.trc20_sent == [(ONETIME, 12_500_000)]
    assert len(api.orders) <= 1


def test_trx_payout_rents_nothing(chain, api, payout):
    chain.trx.transfer.side_effect = lambda *args: MagicMock(
        _raw_data={"expiration": 0}
    )
    wallet.Wallet("TRX").transfer(ONETIME, Decimal(1))
    assert api.requests == []


def test_list_of_payouts_waits_once_when_the_service_is_down(chain, api, payout):
    api.faults[ESTIMATE] = [500] * 1000
    started = time.monotonic()
    for _ in range(5):
        assert payout()["status"] == "success"
    assert time.monotonic() - started < 2
    assert len(chain.trc20_sent) == 5


def test_list_of_payouts_pays_once_for_energy_that_never_arrives(chain, api, payout):
    api.delivers = False
    for _ in range(5):
        assert payout()["status"] == "success"
    assert len(api.orders) == 1
    assert len(chain.trc20_sent) == 5


def test_rental_starts_again_after_the_pause(chain, api, monkeypatch):
    monkeypatch.setattr(energy_rental, "PAUSE_AFTER_TIMEOUT", 0.1)
    api.delivers = False
    assert rent(chain) is False
    api.delivers = True
    assert rent(chain) is False
    time.sleep(0.1)
    assert rent(chain) is True


def test_used_up_order_neither_waits_nor_pauses(chain, api, monkeypatch):
    assert rent(chain, order_key="key") is True
    chain.energy = 0
    handle = api.handle
    monkeypatch.setattr(
        api,
        "handle",
        lambda path, body: {**handle(path, body), "status": "completed"},
    )
    started = time.monotonic()
    assert rent(chain, order_key="key") is False
    assert time.monotonic() - started < 0.5
    monkeypatch.setattr(api, "handle", handle)
    assert rent(chain, order_key="another") is True
