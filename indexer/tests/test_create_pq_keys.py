import base64

import pytest
from pytoniq_core import Address, Cell, begin_cell

from event_classifier import process_trace


TRACE = 'hFbFBeQ9VAFwAAkBtMW12x9717DagEwu6U22kGHN-oA=.lz4'
WALLET = Address('UQAAf3HcKOdXjga9FrvhU2Hd36VqQCItxJECYeBapsFLzpVA').to_str(False).upper()
ML_HASH = '7d6eb0d31ed1d0f7e1e0d8f9a14393b19d8012839f853b6cca00fa216d273193'
SLH_HASH = '0c64005c721ef45377a68c08d55ce5f9b0b02b7784685e95cab78c186faf8661'


@pytest.mark.trace_file(TRACE)
@pytest.mark.asyncio
async def test_create_pq_keys_mainnet_one_nanoton_with_no_gas(trace_data):
    trace, _ = trace_data
    send, receive = trace.transactions
    outgoing, = [msg for msg in send.messages if msg.direction == 'out']
    incoming, = receive.messages
    assert outgoing.source == outgoing.destination == WALLET
    assert outgoing.value == 1 and outgoing.opcode == 0x5253564B
    assert outgoing.msg_hash == incoming.msg_hash
    assert not send.aborted and receive.aborted and receive.skipped_reason == 'no_gas'

    _, state, actions, _ = await process_trace(trace)
    assert state == 'ok'
    publication, = [action for action in actions if action.type == 'create_pq_keys']
    assert publication.source == publication.destination == WALLET
    assert publication.value == 1
    assert publication.success is True
    assert publication.extra == {
        'version': 1, 'network_global_id': -239,
        'ml_dsa_44_hash': ML_HASH, 'slh_dsa_sha2_192s_hash': SLH_HASH,
    }
    assert {a.type for a in actions if not a.parent_action_id} == {'contract_deploy', 'create_pq_keys'}
    legacy_call, = [a for a in actions if a.type == 'call_contract']
    assert legacy_call.parent_action_id == publication.action_id
    assert legacy_call.success is False


@pytest.mark.trace_file(TRACE)
@pytest.mark.asyncio
async def test_create_pq_keys_funded_self_transfer(trace_data):
    trace, _ = trace_data
    send, receive = trace.transactions
    outgoing, = [msg for msg in send.messages if msg.direction == 'out']
    outgoing.value = receive.messages[0].value = 1_000_000
    receive.aborted = False
    receive.skipped_reason = None
    _, state, actions, _ = await process_trace(trace)
    assert state == 'ok'
    publication, = [a for a in actions if a.type == 'create_pq_keys']
    assert publication.value == 1_000_000 and publication.success
    legacy_call, = [a for a in actions if a.type == 'call_contract']
    assert legacy_call.success


@pytest.mark.trace_file(TRACE)
@pytest.mark.asyncio
async def test_create_pq_keys_requires_an_emitted_message(trace_data):
    trace, _ = trace_data
    sender = trace.transactions[0]
    # The signed wallet request contains an RSVK body, but emitted no message.
    sender.aborted = True
    sender.orig_status = sender.end_status = 'active'
    sender.messages = [msg for msg in sender.messages if msg.direction == 'in']
    trace.transactions = [sender]
    _, state, actions, _ = await process_trace(trace)
    assert state == 'ok'
    assert all(action.type != 'create_pq_keys' for action in actions)


@pytest.mark.trace_file(TRACE)
@pytest.mark.asyncio
@pytest.mark.parametrize('change', ['sender', 'bounced', 'network', 'wallet', 'version', 'ml_tag',
                                    'slh_tag', 'extra_bit', 'extra_ref', 'truncated'])
async def test_create_pq_keys_invalid_publication_remains_a_call(trace_data, change):
    trace, _ = trace_data
    msg = trace.transactions[1].messages[0]
    if change == 'sender':
        msg.source = '0:' + '11' * 32
    elif change == 'bounced':
        msg.bounced = True
    else:
        original = Cell.one_from_boc(base64.b64decode(msg.message_content.body))
        bits = original.bits.copy()
        if change == 'truncated':
            bits.pop()
        elif change == 'extra_bit':
            bits.append(0)
        elif change != 'extra_ref':
            offset = {'version': 32, 'network': 40, 'wallet': 83, 'ml_tag': 339, 'slh_tag': 603}[change]
            bits.invert(offset)
        refs = [begin_cell().end_cell()] if change == 'extra_ref' else []
        msg.message_content.body = base64.b64encode(Cell(bits, refs).to_boc()).decode()
    _, state, actions, _ = await process_trace(trace)
    assert state == 'ok'
    assert {a.type for a in actions} == {'contract_deploy', 'call_contract'}
