import base64

import pytest
from pytoniq_core import Address, Cell, begin_cell

from event_classifier import process_trace


MAINNET_V1 = 'hFbFBeQ9VAFwAAkBtMW12x9717DagEwu6U22kGHN-oA=.lz4'
# Local W5R1 executions with the public MTW SHA-512 vector, not mainnet transactions.
V2_ONE_NANOTON = 'S1UoXTW1Xn0GwZurMs51oJDDwZHlV7NZ3b5-PsrCnnw=.lz4'
V2_FUNDED = 'Oolzz5fdvDzkbrTGys8FqKi-4E3pXMymRyYKF1kFKN8=.lz4'
WALLET = Address('UQAAf3HcKOdXjga9FrvhU2Hd36VqQCItxJECYeBapsFLzpVA').to_str(False).upper()
ML_HASH = ('00342a64d9a6ca60c905b85054d21fbb9aefc1739d5d30e30de438480b4aea91'
           '4631789af8f8ce3406aed9b9f50a0cc13d09806e267e00517058b95a99d264bc')
SLH_HASH = ('8e060ed8829e43ff0d7c3abd893fce1c5bac36f36ea473a4ef4932955203339f'
            '891d8d6e23791bc660cbb7b11f7cfde0f345654c451d7d6e4e1cc6063150b4f2')


@pytest.mark.trace_file(V2_ONE_NANOTON)
@pytest.mark.asyncio
async def test_create_pq_keys_one_nanoton_with_no_gas(trace_data):
    trace, _ = trace_data
    send, receive = trace.transactions
    outgoing, = [msg for msg in send.messages if msg.direction == 'out']
    incoming, = receive.messages
    assert outgoing.source == outgoing.destination == WALLET
    assert outgoing.value == 1 and outgoing.opcode == 0x5253564B
    assert outgoing.msg_hash == incoming.msg_hash
    assert outgoing.body_hash == incoming.body_hash == 'FFgPYOisWap4HfUHI39CLN71fJw9CD6qCxv6MdZfv24='
    assert not send.aborted and receive.aborted and receive.skipped_reason == 'no_gas'

    _, state, actions, _ = await process_trace(trace)
    assert state == 'ok'
    publication, = [action for action in actions if action.type == 'create_pq_keys']
    assert publication.source == publication.destination == WALLET
    assert publication.value == 1
    assert publication.success is True
    assert publication.extra == {
        'version': 2, 'network_global_id': -239,
        'ml_dsa_44_hash': ML_HASH, 'slh_dsa_sha2_192s_hash': SLH_HASH,
    }
    assert {a.type for a in actions if not a.parent_action_id} == {'contract_deploy', 'create_pq_keys'}
    legacy_call, = [a for a in actions if a.type == 'call_contract']
    assert legacy_call.parent_action_id == publication.action_id
    assert legacy_call.success is False


@pytest.mark.trace_file(V2_FUNDED)
@pytest.mark.asyncio
async def test_create_pq_keys_funded_self_transfer(trace_data):
    trace, _ = trace_data
    _, state, actions, _ = await process_trace(trace)
    assert state == 'ok'
    publication, = [a for a in actions if a.type == 'create_pq_keys']
    assert publication.value == 1_000_000 and publication.success
    legacy_call, = [a for a in actions if a.type == 'call_contract']
    assert legacy_call.success


@pytest.mark.trace_file(MAINNET_V1)
@pytest.mark.asyncio
async def test_v1_publication_remains_a_call(trace_data):
    trace, _ = trace_data
    _, state, actions, _ = await process_trace(trace)
    assert state == 'ok'
    assert {a.type for a in actions} == {'contract_deploy', 'call_contract'}


@pytest.mark.trace_file(V2_ONE_NANOTON)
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


@pytest.mark.trace_file(V2_FUNDED)
@pytest.mark.asyncio
@pytest.mark.parametrize('change', ['sender', 'bounced', 'network', 'wallet', 'version', 'ml_tag',
                                     'extra_bit', 'extra_ref', 'missing_ref', 'truncated', 'slh_tag',
                                     'slh_truncated', 'slh_extra_bit', 'slh_extra_ref'])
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
        refs = original.refs.copy()
        if change.startswith('slh_'):
            slh = refs[0].bits.copy()
            if change == 'slh_tag':
                slh.invert(0)
            elif change == 'slh_truncated':
                slh.pop()
            elif change == 'slh_extra_bit':
                slh.append(0)
            refs = [Cell(slh, [begin_cell().end_cell()] if change == 'slh_extra_ref' else [])]
        elif change == 'truncated':
            bits.pop()
        elif change == 'extra_bit':
            bits.append(0)
        elif change == 'extra_ref':
            refs.append(begin_cell().end_cell())
        elif change == 'missing_ref':
            refs.clear()
        else:
            offset = {'version': 32, 'network': 40, 'wallet': 83, 'ml_tag': 339}[change]
            bits.invert(offset)
        msg.message_content.body = base64.b64encode(Cell(bits, refs).to_boc()).decode()
    _, state, actions, _ = await process_trace(trace)
    assert state == 'ok'
    assert {a.type for a in actions} == {'contract_deploy', 'call_contract'}
