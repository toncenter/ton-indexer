import io
import json

import pytest

from tests.utils import api_fixture


LIBRARY_BOC = "te6ccgEBAQEAAgAAAA=="


def _client(response):
    payload = json.dumps({"ok": True, "result": response}).encode()
    return api_fixture.ApiClient(api_key="test", opener=lambda request: io.BytesIO(payload))


def test_trace_fixture_preserves_external_message_count():
    tx_hash = "12" * 32

    class Client:
        def get_v3(self, endpoint, **params):
            return {"traces": [{
                "trace_id": tx_hash, "mc_seqno_start": "100", "mc_seqno_end": "100",
                "start_lt": "10", "end_lt": "10", "start_utime": 42, "end_utime": 42,
                "trace_info": {"transactions": 1, "messages": 3},
                "transactions": {tx_hash: {"lt": "10", "mc_block_seqno": 100, "account": "0:" + "0" * 64}},
            }]}

    header = api_fixture.resolve_trace(Client(), tx_hash)["trace"]
    assert (header["tx_count"], header["msg_count"]) == (1, 3)


def test_get_library_parses_toncenter_v2_library_result():
    response = {
        "@type": "smc.libraryResult",
        "result": [{
            "@type": "smc.libraryEntry",
            "data": LIBRARY_BOC,
            "hash": "j0Utek39dAZraCNlF3JZ7QVzRDW+drX9S9XYryt8PWg=",
        }],
    }

    library = _client(response).get_library(bytes.fromhex("8f452d7a4dfd74066b682365177259ed05734435be76b5fd4bd5d8af2b7c3d68"))

    assert library == api_fixture.Cell.one_from_boc(api_fixture.base64.b64decode(LIBRARY_BOC))


@pytest.mark.parametrize("response", [
    {"@type": "smc.libraryResult", "result": []},
    {"@type": "smc.libraryResult", "result": [{}]},
])
def test_get_library_reports_missing_data(response):
    client = _client(response)

    with pytest.raises(api_fixture.ApiError, match="library for 00"):
        client.get_library(bytes(32))


def test_method_propagates_library_api_error():
    class Client:
        def run_get_method(self, address, method, seqno, stack):
            raise api_fixture.ApiError("library fetch failed")

    with pytest.raises(api_fixture.ApiError, match="library fetch failed"):
        api_fixture._method(Client(), "0:00", "get_wallet_data", 1)


def test_interface_methods_propagates_nested_api_error():
    class Client:
        def run_get_method(self, address, method, seqno, stack):
            if method == "get_assets":
                return {"stack": [api_fixture._number_entry(0), api_fixture._number_entry(0)]}
            if method == "is_stable":
                return {"stack": [api_fixture._number_entry(1)]}
            if method == "get_pool_address":
                raise api_fixture.ApiError("factory fetch failed")
            return None

    with pytest.raises(api_fixture.ApiError, match="factory fetch failed"):
        api_fixture._interface_methods(Client(), "0:" + "AB" * 32, 1, "code-hash")


def test_collect_interfaces_propagates_state_api_error():
    class Client:
        def get_address_information(self, address, seqno):
            raise api_fixture.ApiError("state fetch failed")

    with pytest.raises(api_fixture.ApiError, match="state fetch failed"):
        api_fixture.collect_interfaces(Client(), ["0:" + "AB" * 32], 1)
