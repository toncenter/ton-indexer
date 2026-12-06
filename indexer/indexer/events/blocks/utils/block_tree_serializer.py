from __future__ import annotations

import base64
import hashlib
import logging

from indexer.core.database import Action, FinalityState, Trace
from indexer.events.blocks.basic_blocks import CallContractBlock, TonTransferBlock
from indexer.events.blocks.core import Block
from indexer.events.blocks.dns import (
    ChangeDnsRecordBlock,
    DeleteDnsRecordBlock,
    DnsRenewBlock,
)
from indexer.events.blocks.ethena_staking import EthenaWithdrawalRequestBlock, EthenaDepositBlock
from indexer.events.blocks.evaa import (
    EvaaLiquidateBlock,
    EvaaSupplyBlock,
    EvaaWithdrawBlock,
)
from indexer.events.blocks.jettons import (
    JettonBurnBlock,
    JettonMintBlock,
    JettonTransferBlock,
)
from indexer.events.blocks.jvault import (
    JVaultClaimBlock,
    JVaultStakeBlock,
    JVaultUnstakeBlock, JVaultUnstakeRequestBlock,
)
from indexer.events.blocks.liquidity import (
    CoffeeCreatePoolBlock,
    CoffeeCreatePoolCreatorBlock,
    CoffeeCreateVaultBlock,
    DedustDepositLiquidity,
    DedustDepositLiquidityPartial,
    ToncoDeployPoolBlock,
    ToncoDepositLiquidityBlock,
    ToncoWithdrawLiquidityBlock,
)
from indexer.events.blocks.multisig import (
    MultisigApproveBlock,
    MultisigCreateOrderBlock,
    MultisigExecuteBlock,
)
from indexer.events.blocks.auction import (
    NftPutOnSaleBlock,
    NftPutOnAuctionBlock,
    AuctionOutbidBlock,
    NftCancelSaleBlock,
    NftFinishAuctionBlock,
    NftCancelAuctionBlock,
    DnsReleaseBlock, UpdateSaleBlock
)
from indexer.events.blocks.nft import NftDiscoveryBlock, NftMintBlock, NftTransferBlock, NftPurchaseBlock
from indexer.events.blocks.staking import (
    CoffeeStakingClaimRewardsBlock,
    CoffeeStakingDepositBlock,
    CoffeeStakingWithdrawBlock,
    NominatorPoolDepositBlock,
    NominatorPoolWithdrawRequestBlock,
    TONStakersDepositBlock,
    TONStakersWithdrawBlock,
    TONStakersWithdrawRequestBlock,
)
from indexer.events.blocks.subscriptions import SubscriptionBlock, UnsubscribeBlock
from indexer.events.blocks.swaps import JettonSwapBlock
from indexer.events.blocks.utils import AccountId, Asset, Amount
from indexer.events.blocks.vesting import (
    VestingAddWhiteListBlock,
    VestingSendMessageBlock,
)
from indexer.events.blocks.layerzero import (
    LayerZeroCommitPacketBlock,
    LayerZeroSendBlock,
    LayerZeroReceiveBlock,
    LayerZeroSendData,
    LayerZeroDvnVerifyBlock,
    LayerZeroSendTokensBlock,
)
from indexer.events.blocks.tgbtc import TgBTCDkgLogBlock, TgBTCMintBlock, TgBTCBurnBlock, TgBTCNewKeyBlock
from indexer.events.blocks.tgwallet import ChangeWalletKeyBlock

logger = logging.getLogger(__name__)

def _addr(addr: AccountId | Asset | None) -> str | None:
    if addr is None:
        return None
    if isinstance(addr, Asset):
        return addr.jetton_address.as_str() if addr.jetton_address is not None else None
    else:
        return addr.as_str()

def _value(amount: Amount | None):
    if amount is None:
        return None
    return amount.value


def _dget(data, key):
    """Read a field from a block's `data` regardless of representation: a dict
    (the declarative-build product — a plain btype + map, matching the C++
    engine's canonical output) or a dataclass/object (the legacy build cores).
    Dict lookup first, attribute fallback. Used only by the `_fill_*` of
    matchers with a declarative `.mch` build, which must serve both paths."""
    if isinstance(data, dict):
        return data[key]
    return getattr(data, key)


def _root_event_node(block: Block):
    return min(block.event_nodes, key=lambda n: n.get_lt())


def _calc_action_id(block: Block) -> str:
    root_event_node = _root_event_node(block)
    key = ""
    if root_event_node.message is not None:
        key = root_event_node.message.msg_hash
    else:
        key = root_event_node.get_tx_hash()
    key += block.btype
    h = hashlib.sha256(key.encode())
    return base64.b64encode(h.digest()).decode()


GASLESS_REQUEST_BTYPE = 'gasless_request'


def _build_gasless_request_ids(blocks: list[Block]) -> dict[int, str]:
    """
    Maps the event node every gasless request marker was built from to that marker's action id.
    The ids are deterministic (see _calc_action_id), so they can be computed before serialization.
    """
    return dict(
        (id(_root_event_node(block)), _calc_action_id(block))
        for block in blocks
        if block.btype == GASLESS_REQUEST_BTYPE
    )


def _set_parent_gasless_action(block: Block, action: Action, gasless_request_ids: dict[int, str]):
    """
    Links an action that is the immediate result of a relayed (gas-free) request to its
    gasless_request marker. Only the request message itself and its direct children qualify:
    anything deeper is a separate logical step (what the receiving wallet does on its own),
    not a result of the request. Nested relaying therefore chains naturally - the inner
    gasless_request marker points at the outer one.
    """
    if not gasless_request_ids:
        return
    node = _root_event_node(block)
    gasless_action_id = None
    if block.btype not in (GASLESS_REQUEST_BTYPE, 'call_contract'):
        # a matcher may have merged the relayed request message itself into a composite block
        gasless_action_id = gasless_request_ids.get(id(node))
    if gasless_action_id is None and node.parent is not None:
        gasless_action_id = gasless_request_ids.get(id(node.parent))
    if gasless_action_id is None:
        return
    extra = action.extra if isinstance(action.extra, dict) else {}
    action.extra = {**extra, 'parent_gasless_action': gasless_action_id}


def _base_block_to_action(block: Block, trace_id: str, finality: FinalityState) -> Action:
    action_id = _calc_action_id(block)
    tx_hashes = list(set(n.get_tx_hash() for n in block.event_nodes))
    mc_seqno_end = max(n.get_tx().mc_block_seqno for n in block.event_nodes if n.get_tx() is not None)
    accounts = []
    for n in block.event_nodes:
        if n.is_tick_tock:
            accounts.append(n.tick_tock_tx.account)
        else:
            accounts.append(n.message.transaction.account)

    action = Action(
        trace_id=trace_id,
        type=block.btype,
        action_id=action_id,
        tx_hashes=tx_hashes,
        start_lt=block.min_lt,
        end_lt=block.max_lt,
        start_utime=block.min_utime,
        end_utime=block.max_utime,
        success=not block.failed,
        mc_seqno_end=mc_seqno_end,
        finality=finality,
        value_extra_currencies=dict(),
    )
    action.accounts = accounts
    return action


def _fill_call_contract_action(block: CallContractBlock, action: Action):
    action.opcode = block.opcode
    action.value = block.data['value'].value
    action.source = block.data['source'].as_str() if block.data['source'] is not None else None
    action.destination = block.data['destination'].as_str() if block.data['destination'] is not None else None
    extra_currencies = block.data['extra_currencies'] if 'extra_currencies' in block.data else None
    if extra_currencies is not None:
        action.value_extra_currencies = extra_currencies
    else:
        action.value_extra_currencies = dict()


def _fill_ton_transfer_action(block: TonTransferBlock, action: Action):
    action.value = block.value
    action.source = block.data['source'].as_str() if block.data['source'] is not None else None
    action.destination = block.data['destination'].as_str() if block.data['destination'] is not None else None
    content = block.data['comment'].replace("\u0000", "") if block.data['comment'] is not None else None
    action.ton_transfer_data = {'content': content, 'encrypted': block.data['encrypted']}
    extra_currencies = block.data['extra_currencies'] if 'extra_currencies' in block.data else None
    if extra_currencies is not None:
        action.value_extra_currencies = extra_currencies
    else:
        action.value_extra_currencies = dict()


def _fill_jetton_transfer_action(block: JettonTransferBlock, action: Action):
    action.source = block.data['sender'].as_str()
    action.source_secondary = _addr(block.data['sender_wallet'])
    action.destination = block.data['receiver'].as_str()
    action.destination_secondary = _addr(block.data['receiver_wallet']) if 'receiver_wallet' in block.data else None
    action.amount = block.data['amount'].value
    asset = block.data['asset']
    if asset is None or asset.is_ton:
        action.asset = None
    else:
        action.asset = asset.jetton_address.as_str()
    comment = None
    if block.data['comment'] is not None:
        if block.data['encrypted_comment']:
            comment = base64.b64encode(block.data['comment']).decode('utf-8')
        else:
            comment = block.data['comment'].decode('utf-8', errors='backslashreplace').replace("\u0000", "")
    action.jetton_transfer_data = {
        'query_id': block.data['query_id'],
        'response_destination': block.data['response_address'].as_str() if block.data[
                                                                           'response_address'] is not None else None,
        'forward_amount': block.data['forward_amount'].value,
        'custom_payload': block.data['custom_payload'],
        'forward_payload': block.data['forward_payload'],
        'comment': comment,
        'is_encrypted_comment': block.data['encrypted_comment']
    }


def _fill_nft_transfer_action(block: NftTransferBlock, action: Action):
    if 'prev_owner' in block.data and block.data['prev_owner'] is not None:
        action.source = block.data['prev_owner'].as_str()
    action.destination = block.data['new_owner'].as_str()
    action.asset_secondary = block.data['nft']['address'].as_str()
    if block.data['nft']['collection'] is not None:
        action.asset = block.data['nft']['collection']['address'].as_str()
    marketplace = None
    real_prev_owner = None
    marketplace_address = None
    if 'marketplace' in block.data and block.data['marketplace'] is not None:
        marketplace = block.data['marketplace']
    if 'real_prev_owner' in block.data and block.data['real_prev_owner'] is not None:
        real_prev_owner = block.data['real_prev_owner']
    if 'marketplace_address' in block.data and block.data['marketplace_address'] is not None:
        marketplace_address = block.data['marketplace_address']
    action.nft_transfer_data = {
        'query_id': block.data['query_id'],
        'is_purchase': block.data['is_purchase'],
        'price': block.data['price'].value if 'price' in block.data and block.data['is_purchase'] else None,
        'nft_item_index': block.data['nft']['index'],
        'forward_amount': block.data['forward_amount'].value if block.data['forward_amount'] is not None else None,
        'custom_payload': block.data['custom_payload'],
        'forward_payload': block.data['forward_payload'],
        'response_destination': block.data['response_destination'].as_str() if block.data['response_destination'] else None,
        'marketplace': marketplace,
        'marketplace_address': _addr(marketplace_address),
        'real_prev_owner': _addr(real_prev_owner),
        'payout_amount': _value(block.data['payout_amount']) if 'payout_amount' in block.data else None,
        'payout_comment_encrypted': block.data.get('payout_comment_encrypted', None),
        'payout_comment_encoded': block.data.get('payout_comment_encoded', None),
        'payout_comment': block.data.get('payout_comment', None),
        'royalty_amount': _value(block.data['royalty_amount']) if 'royalty_amount' in block.data else None,
    }
    action.nft_listing_data = {
        'marketplace_fee_address': _addr(block.data['payout_address']) if 'payout_address' in block.data else None,
        'royalty_address': _addr(block.data['royalty_address']) if 'royalty_address' in block.data else None,
    }

def _fill_nft_purchase_action(block: NftPurchaseBlock, action: Action):
    # dual-access via _dget: legacy NftPurchaseData dataclass OR the declarative
    # getgems/telegram_nft build's dict (both carry identical field names).
    if _dget(block.data, 'prev_owner') is not None:
        action.source = _addr(_dget(block.data, 'prev_owner'))
    action.destination = _addr(_dget(block.data, 'new_owner'))
    action.asset_secondary = _addr(_dget(block.data, 'nft_address'))
    action.asset = _addr(_dget(block.data, 'collection_address'))
    action.nft_transfer_data = {
        'query_id': _dget(block.data, 'query_id'),
        'is_purchase': True,
        'price': _value(_dget(block.data, 'price')),
        'nft_item_index': _dget(block.data, 'nft_index'),
        'forward_amount':  _value(_dget(block.data, 'forward_amount')),
        'custom_payload': _dget(block.data, 'custom_payload'),
        'forward_payload': _dget(block.data, 'forward_payload'),
        'response_destination': _addr(_dget(block.data, 'response_destination')),
        'marketplace': _dget(block.data, 'marketplace'),
        'marketplace_address': _addr(_dget(block.data, 'marketplace_address')),
        'real_prev_owner': _addr(_dget(block.data, 'real_prev_owner')),
        'payout_amount': _value(_dget(block.data, 'payout_amount')),
        'payout_comment_encrypted': _dget(block.data, 'payout_comment_encrypted'),
        'payout_comment_encoded': _dget(block.data, 'payout_comment_encoded'),
        'payout_comment': _dget(block.data, 'payout_comment'),
    }

def _fill_nft_discovery_action(block: NftDiscoveryBlock, action: Action):
    # dual-access via _dget: legacy NftDiscoveryBlockData dataclass OR the
    # declarative specs/nft_sale.mch out{} dict (identical key names).
    action.source = _addr(_dget(block.data, 'sender'))
    action.asset = _addr(_dget(block.data, 'result_collection'))
    action.asset_secondary = _addr(_dget(block.data, 'nft'))
    action.nft_transfer_data = {
        "nft_item_index": _dget(block.data, 'result_index'),
    }

def _fill_nft_mint_action(block: NftMintBlock, action: Action):
    if block.data["source"]:
        action.source = block.data["source"].as_str()
    action.destination = block.data["address"].as_str()
    action.asset_secondary = action.destination
    action.opcode = block.data['opcode']
    if block.data["collection"]:
        action.asset = block.data["collection"].as_str()
    action.nft_mint_data = {
        'nft_item_index': block.data["index"],
    }


def _fill_nft_put_on_sale_action(block: NftPutOnSaleBlock, action: Action):
    # dual-access via _dget: legacy NftPutOnSaleBlockData dataclass OR the
    # declarative specs/nft_sale.mch out{} dict (identical key names).
    action.source = _addr(_dget(block.data, 'owner'))
    action.source_secondary = _addr(_dget(block.data, 'listing_address'))
    action.destination = _addr(_dget(block.data, 'sale_address'))
    action.nft_transfer_data = {
        'marketplace_address': _addr(_dget(block.data, 'marketplace_address')),
    }
    action.asset = _addr(_dget(block.data, 'nft_collection'))
    action.asset_secondary = _addr(_dget(block.data, 'nft_address'))
    action.nft_listing_data = {
        'nft_item_index': _dget(block.data, 'nft_index'),
        'full_price': _value(_dget(block.data, 'full_price')),
        'marketplace_fee': _value(_dget(block.data, 'marketplace_fee')),
        'royalty_amount': _value(_dget(block.data, 'royalty_amount')),
        'marketplace_fee_address': _addr(_dget(block.data, 'marketplace_fee_address')),
        'marketplace': _dget(block.data, 'marketplace'),
        'royalty_address': _addr(_dget(block.data, 'royalty_address')),
        # Auction fields set to null
        'mp_fee_factor': None,
        'mp_fee_base': None,
        'royalty_fee_base': None,
        'max_bid': None,
        'min_bid': None,
    }

def _fill_sale_update_action(block: UpdateSaleBlock, action: Action):
    # dual-access via _dget: legacy UpdateSaleData dataclass OR the declarative
    # specs/nft_sale.mch out{} dict (identical key names).
    action.source = _addr(_dget(block.data, 'sender'))
    action.destination = _addr(_dget(block.data, 'sale_contract'))
    action.asset_secondary = _addr(_dget(block.data, 'nft_address'))
    action.nft_listing_data = {
        'full_price': _value(_dget(block.data, 'new_full_price')),
        'royalty_amount': _value(_dget(block.data, 'new_royalty_amount')),
        'marketplace_fee': _value(_dget(block.data, 'new_marketplace_fee')),
    }
    action.nft_transfer_data = {
        'marketplace_address': _addr(_dget(block.data, 'marketplace_address')),
    }
    action.accounts.append(action.asset_secondary)


def _fill_nft_put_on_auction_action(block: NftPutOnAuctionBlock, action: Action):
    # dual-access via _dget: legacy NftPutOnAuctionBlockData dataclass OR the
    # declarative specs/teleitem_auction.mch out{} dict (identical key names).
    action.source = _addr(_dget(block.data, 'owner'))
    action.source_secondary = _addr(_dget(block.data, 'listing_address'))
    action.destination = _addr(_dget(block.data, 'auction_address'))
    action.asset = _addr(_dget(block.data, 'nft_collection'))
    action.asset_secondary = _addr(_dget(block.data, 'nft_address'))
    action.nft_transfer_data = {
        'marketplace_address': _addr(_dget(block.data, 'marketplace_address')),
    }
    action.nft_listing_data = {
        'nft_item_index': _dget(block.data, 'nft_index'),
        'mp_fee_factor': _value(_dget(block.data, 'mp_fee_factor')),
        'mp_fee_base': _value(_dget(block.data, 'mp_fee_base')),
        'royalty_fee_base': _value(_dget(block.data, 'royalty_fee_base')),
        'max_bid': _value(_dget(block.data, 'max_bid')),
        'min_bid': _value(_dget(block.data, 'min_bid')),
        'marketplace_fee_address': _addr(_dget(block.data, 'mp_fee_address')),  # unified field
        'marketplace': _dget(block.data, 'marketplace'),
        'royalty_address': _addr(_dget(block.data, 'royalty_fee_addr')),  # unified field
        # Sale fields set to null
        'full_price': None,
        'marketplace_fee': None,
        'royalty_amount': None,
    }


def _convert_peer_swap(peer_swap: dict) -> dict:
    in_obj = peer_swap['in']
    out_obj = peer_swap['out']
    return {
        'amount_in': in_obj['amount'].value,
        'asset_in': in_obj['asset'].jetton_address.as_str() if in_obj['asset'].jetton_address is not None else None,
        'amount_out': out_obj['amount'].value,
        'asset_out': out_obj['asset'].jetton_address.as_str() if out_obj['asset'].jetton_address is not None else None,
    }


def _fill_jetton_swap_action(block: JettonSwapBlock, action: Action):
    dex_incoming_transfer = {
        'amount': block.data['dex_incoming_transfer']['amount'].value,
        'source': _addr(block.data['dex_incoming_transfer']['source']),
        'source_jetton_wallet': _addr(block.data['dex_incoming_transfer']['source_jetton_wallet']),
        'destination': _addr(block.data['dex_incoming_transfer']['destination']),
        'destination_jetton_wallet': _addr(block.data['dex_incoming_transfer']['destination_jetton_wallet']),
        'asset': _addr(block.data['dex_incoming_transfer']['asset'])
    }
    dex_outgoing_transfer = {
        'amount': block.data['dex_outgoing_transfer']['amount'].value,
        'source': _addr(block.data['dex_outgoing_transfer']['source']),
        'source_jetton_wallet': _addr(block.data['dex_outgoing_transfer']['source_jetton_wallet']),
        'destination': _addr(block.data['dex_outgoing_transfer']['destination']),
        'destination_jetton_wallet': _addr(block.data['dex_outgoing_transfer']['destination_jetton_wallet']),
        'asset': _addr(block.data['dex_outgoing_transfer']['asset'])
    }
    action.asset = dex_incoming_transfer['asset']
    action.asset2 = dex_outgoing_transfer['asset']
    if block.data['dex'] in ('stonfi_v2', 'dedust', 'dedust_v2', 'tonco'):
        action.asset = _addr(block.data['source_asset'])
        action.asset2 = _addr(block.data['destination_asset'])
    action.source = dex_incoming_transfer['source']
    action.source_secondary = dex_incoming_transfer['source_jetton_wallet']
    action.destination = dex_outgoing_transfer['destination']
    action.destination_secondary = dex_outgoing_transfer['destination_jetton_wallet']
    if 'destination_wallet' in block.data and block.data['destination_wallet'] is not None:
        action.destination_secondary = _addr(block.data['destination_wallet'])
    if 'destination_asset' in block.data and block.data['destination_asset'] is not None:
        action.asset2 = _addr(block.data['destination_asset'])
    min_out_amount = None
    if 'min_out_amount' in block.data:
        min_out_amount = block.data['min_out_amount'].value if block.data['min_out_amount'] is not None else None
    action.jetton_swap_data = {
        'dex': block.data['dex'],
        'sender': _addr(block.data['sender']),
        'dex_incoming_transfer': dex_incoming_transfer,
        'dex_outgoing_transfer': dex_outgoing_transfer,
        'min_out_amount': min_out_amount
    }
    if 'peer_swaps' in block.data and block.data['peer_swaps'] is not None:
        action.jetton_swap_data['peer_swaps'] = [_convert_peer_swap(swap) for swap in block.data['peer_swaps']]

def _fill_dedust_v2_deposit_liquidity(block: Block, action: Action):
    action.type = 'dex_deposit_liquidity'
    action.source = _addr(block.data['sender'])
    action.destination = _addr(block.data['pool'])
    if block.data.get('deposit_contract') is not None:
        action.destination_secondary = _addr(block.data['deposit_contract'])

    def _amt(key):
        v = block.data.get(key)
        return v.value if v is not None else None

    vault_excesses = []
    for asset, amount in (block.data.get('vault_excesses') or []):
        vault_excesses.append({'asset': _addr(asset), 'amount': amount.value if amount is not None else None})

    action.dex_deposit_liquidity_data = {
        'dex': block.data['dex'],
        'asset1': _addr(block.data.get('asset_1')),
        'amount1': _amt('amount_1'),
        'asset2': _addr(block.data.get('asset_2')),
        'amount2': _amt('amount_2'),
        'user_jetton_wallet_1': _addr(block.data.get('sender_wallet_1')),
        'user_jetton_wallet_2': _addr(block.data.get('sender_wallet_2')),
        'lp_tokens_minted': _amt('lp_tokens_minted'),
        'target_asset_1': _addr(block.data.get('asset_1')),
        'target_amount_1': _amt('target_amount_1'),
        'target_asset_2': _addr(block.data.get('asset_2')),
        'target_amount_2': _amt('target_amount_2'),
        'vault_excesses': vault_excesses,
    }

def _fill_dedust_v2_deposit_liquidity_partial(block: Block, action: Action):
    action.type = 'dex_deposit_liquidity'
    _fill_dex_deposit_liquidity(block, action)
    if block.data.get('deposit_contract') is not None:
        action.destination_secondary = _addr(block.data['deposit_contract'])

def _fill_dedust_v2_claim_fees(block: Block, action: Action):
    action.source = _addr(block.data['sender'])
    action.destination = _addr(block.data['pool'])
    action.destination_secondary = _addr(block.data['position'])
    action.dex_withdraw_liquidity_data = {
        'dex': block.data['dex'],
        'amount1': block.data['amount_x'].value if block.data['amount_x'] is not None else None,
        'amount2': block.data['amount_y'].value if block.data['amount_y'] is not None else None,
        'asset1_out': _addr(block.data['asset_x']),
        'asset2_out': _addr(block.data['asset_y']),
        'user_jetton_wallet_1': _addr(block.data['user_wallet_x']),
        'user_jetton_wallet_2': _addr(block.data['user_wallet_y']),
        'dex_wallet_1': _addr(block.data['dex_wallet_x']),
        'dex_wallet_2': _addr(block.data['dex_wallet_y']),
        'dex_jetton_wallet_1': _addr(block.data['dex_jetton_wallet_x']),
        'dex_jetton_wallet_2': _addr(block.data['dex_jetton_wallet_y']),
        'is_refund': False,
        'lp_tokens_burnt': None,
    }

def _fill_dedust_v2_claim_reward(block: Block, action: Action):
    action.source = _addr(block.data['sender'])
    action.destination = _addr(block.data['pool'])
    action.destination_secondary = _addr(block.data['position'])
    action.dex_withdraw_liquidity_data = {
        'dex': block.data['dex'],
        'amount1': block.data['amount'].value if block.data['amount'] is not None else None,
        'amount2': None,
        'asset1_out': _addr(block.data['asset']),
        'asset2_out': None,
        'user_jetton_wallet_1': _addr(block.data['user_wallet']),
        'user_jetton_wallet_2': None,
        'dex_wallet_1': _addr(block.data['dex_wallet']),
        'dex_wallet_2': None,
        'dex_jetton_wallet_1': _addr(block.data['dex_jetton_wallet']),
        'dex_jetton_wallet_2': None,
        'is_refund': False,
        'lp_tokens_burnt': None,
    }

def _fill_dex_deposit_liquidity(block: Block, action: Action):
    action.source = _addr(block.data['sender'])
    action.destination = _addr(block.data['pool'])
    action.dex_deposit_liquidity_data = {
        "dex": block.data['dex'],
        "amount1": block.data['amount_1'].value if block.data['amount_1'] is not None else None,
        "amount2": block.data['amount_2'].value if block.data['amount_2'] is not None else None,
        "asset1": _addr(block.data['asset_1']),
        "asset2": _addr(block.data['asset_2']),
        "user_jetton_wallet_1": _addr(block.data['sender_wallet_1']),
        "user_jetton_wallet_2": _addr(block.data['sender_wallet_2']),
        "lp_tokens_minted": block.data['lp_tokens_minted'].value if block.data['lp_tokens_minted'] is not None else None
    }

def _fill_dex_withdraw_liquidity(block: Block, action: Action):
    action.source = _addr(block.data['sender'])
    action.source_secondary = _addr(block.data['sender_wallet'])
    action.destination = _addr(block.data['pool'])
    action.asset = _addr(block.data['asset'])
    action.dex_withdraw_liquidity_data = {
        "dex": block.data['dex'],
        "amount1" : block.data['amount1_out'].value if block.data['amount1_out'] is not None else None,
        "amount2" : block.data['amount2_out'].value if block.data['amount2_out'] is not None else None,
        'asset1_out' : _addr(block.data['asset1_out']),
        'asset2_out' : _addr(block.data['asset2_out']),
        'user_jetton_wallet_1' : _addr(block.data['wallet1']),
        'user_jetton_wallet_2' : _addr(block.data['wallet2']),
        'dex_jetton_wallet_1': _addr(block.data['dex_jetton_wallet_1']),
        'dex_wallet_1': _addr(block.data['dex_wallet_1']),
        'dex_wallet_2': _addr(block.data['dex_wallet_2']),
        'dex_jetton_wallet_2': _addr(block.data['dex_jetton_wallet_2']),
        'is_refund' : block.data['is_refund'],
        'lp_tokens_burnt': block.data['lp_tokens_burnt'].value if block.data['lp_tokens_burnt'] is not None else None
    }

def _fill_tonco_withdraw_liquidity(block: ToncoWithdrawLiquidityBlock, action: Action):
    action.type = 'dex_withdraw_liquidity'
    d = block.data  # dict (declarative build) or ToncoWithdrawLiquidityData (legacy)
    amount1_out, amount2_out = _dget(d, 'amount1_out'), _dget(d, 'amount2_out')
    liquidity_burnt = _dget(d, 'liquidity_burnt')
    action.source = _addr(_dget(d, 'sender'))
    action.source_secondary = None # tonco uses NFT, no LP jetton wallet for sender
    action.destination = _addr(_dget(d, 'pool'))
    action.asset = None # lp asset is nft, not a jetton, so primary asset on action is None
    action.dex_withdraw_liquidity_data = {
        "dex": "tonco",
        "amount1": amount1_out.value if amount1_out is not None else None,
        "amount2": amount2_out.value if amount2_out is not None else None,
        'asset1_out': _addr(_dget(d, 'asset1_out')),
        'asset2_out': _addr(_dget(d, 'asset2_out')),
        'user_jetton_wallet_1': _addr(_dget(d, 'wallet1')),
        'user_jetton_wallet_2': _addr(_dget(d, 'wallet2')),
        'dex_jetton_wallet_1': _addr(_dget(d, 'dex_jetton_wallet_1')),
        'dex_wallet_1': _addr(_dget(d, 'dex_wallet_1')),
        'dex_wallet_2': _addr(_dget(d, 'dex_wallet_2')),
        'dex_jetton_wallet_2': _addr(_dget(d, 'dex_jetton_wallet_2')),
        'lp_tokens_burnt': liquidity_burnt.value if liquidity_burnt is not None else None,
        'burned_nft_index': _dget(d, 'burned_nft_index'),
        'burned_nft_address': _addr(_dget(d, 'burned_nft_address')),
        'tick_lower': _dget(d, 'tick_lower'),
        'tick_upper': _dget(d, 'tick_upper')
    }


def _fill_jetton_burn_action(block: JettonBurnBlock, action: Action):
    action.source = block.data['owner'].as_str()
    action.source_secondary = block.data['jetton_wallet'].as_str()
    action.asset = block.data['asset'].jetton_address.as_str()
    action.amount = block.data['amount'].value


def _fill_change_dns_record_action(block: ChangeDnsRecordBlock, action: Action):
    action.source = block.data['source'].as_str() if block.data['source'] is not None else None
    action.destination = block.data['destination'].as_str()
    dns_record_data = block.data['value']
    data = {
        'value_schema': dns_record_data['schema'],
        'flags': None,
        'address': None,
        'key': block.data['key'].hex(),
    }
    if data['value_schema'] in ('DNSNextResolver', 'DNSSmcAddress'):
        data['value'] = dns_record_data['address'].as_str()
    elif data['value_schema'] == 'DNSAdnlAddress':
        data['value'] = dns_record_data['address'].hex()
        data['flags'] = dns_record_data['flags']
    elif data["value_schema"] == 'DNSStorageAddress':
        data['value'] = dns_record_data['address'].hex()
    if data['value_schema'] == 'DNSSmcAddress':
        data['flags'] = dns_record_data['flags']
    if data['value_schema'] == 'DNSText':
        data['value'] = dns_record_data['dns_text']
    action.change_dns_record_data = data
    action.asset = _addr(block.data['collection_address'])

def _fill_delete_dns_record_action(block: DeleteDnsRecordBlock, action: Action):
    action.source = block.data['source'].as_str() if block.data['source'] is not None else None
    action.destination = block.data['destination'].as_str()
    data = {
        'value_schema': None,
        'flags': None,
        'address': None,
        'key': block.data['key'].hex(),
    }
    action.asset = _addr(block.data['collection_address'])
    action.change_dns_record_data = data

def _fill_tonstakers_deposit_action(block: TONStakersDepositBlock, action: Action):
    action.type = 'stake_deposit'
    action.source = _addr(_dget(block.data, 'source'))
    action.destination = _addr(_dget(block.data, 'pool'))
    action.amount = _dget(block.data, 'value').value
    action.asset = _addr(_dget(block.data, 'asset'))
    tokens_minted = _dget(block.data, 'tokens_minted')
    action.staking_data = {
        'provider': 'liquid_staking',
        'tokens_minted': tokens_minted.value if tokens_minted else None
    }

def _fill_dns_renew_action(block: DnsRenewBlock, action: Action):
    action.source = _addr(block.data['source'])
    action.destination = _addr(block.data['destination'])
    action.asset = _addr(block.data['collection_address'])

def _fill_tonstakers_withdraw_request_action(block: TONStakersWithdrawRequestBlock, action: Action):
    action.source = _addr(_dget(block.data, 'source'))
    action.source_secondary = _addr(_dget(block.data, 'tsTON_wallet'))
    action.destination = _addr(_dget(block.data, 'pool'))
    action.amount = _dget(block.data, 'tokens_burnt').value
    action.type = 'stake_withdrawal_request'
    action.asset = _addr(_dget(block.data, 'asset'))
    action.staking_data = {
        'provider': 'liquid_staking',
        'ts_nft': _addr(_dget(block.data, 'minted_nft'))
    }

def _fill_tonstakers_withdraw_action(block: TONStakersWithdrawBlock, action: Action):
    action.source = _addr(_dget(block.data, 'stake_holder'))
    action.destination = _addr(_dget(block.data, 'pool'))
    action.amount = _dget(block.data, 'amount').value
    action.type = 'stake_withdrawal'
    tokens_burnt = _dget(block.data, 'tokens_burnt')
    action.staking_data = {
        'provider': 'liquid_staking',
        'ts_nft': _addr(_dget(block.data, 'burnt_nft')),
        'tokens_burnt': tokens_burnt.value if tokens_burnt is not None else None,
    }
    action.asset = _addr(_dget(block.data, 'asset'))

def _fill_subscribe_action(block: SubscriptionBlock, action: Action):
    action.source = block.data['subscriber'].as_str()
    action.destination = block.data['beneficiary'].as_str() if block.data['beneficiary'] is not None else None
    action.destination_secondary = block.data['subscription'].as_str()
    action.amount = block.data['amount'].value


def _fill_unsubscribe_action(block: UnsubscribeBlock, action: Action):
    action.source = block.data['subscriber'].as_str()
    action.destination = block.data['beneficiary'].as_str() if block.data['beneficiary'] is not None else None
    action.destination_secondary = block.data['subscription'].as_str()


def _fill_election_action(block: Block, action: Action):
    action.source = block.data['stake_holder'].as_str()
    action.amount = block.data['amount'].value if 'amount' in block.data else None


def _fill_auction_bid_action(block: Block, action: Action):
    action.source = block.data['bidder'].as_str()
    action.destination = block.data['auction'].as_str()
    action.asset_secondary = block.data['nft_address'].as_str()
    action.asset = _addr(block.data['nft_collection'])
    action.nft_transfer_data = {
        'nft_item_index': block.data['nft_item_index'],
        'marketplace': block.data.get('auction_type')
    }
    action.accounts.append(action.asset_secondary)
    action.value = block.data['amount'].value

def _fill_auction_outbid_action(block: AuctionOutbidBlock, action: Action):
    # dual-access via _dget: legacy AuctionOutbidData dataclass OR the
    # declarative specs/nft_sale.mch out{} dict (identical key names).
    action.source = _addr(_dget(block.data, 'auction_address'))
    action.destination = _addr(_dget(block.data, 'bidder'))
    action.source_secondary = _addr(_dget(block.data, 'new_bidder'))
    action.asset_secondary = _addr(_dget(block.data, 'nft'))
    action.asset = _addr(_dget(block.data, 'nft_collection'))
    action.nft_transfer_data = {
        'marketplace': _dget(block.data, 'auction_type')
    }
    action.amount = _value(_dget(block.data, 'amount'))
    action.ton_transfer_data = {
        'comment': _dget(block.data, 'comment')
    }
    action.accounts.append(action.asset_secondary)

def _fill_cancel_nft_trade_action(block: NftCancelSaleBlock|NftFinishAuctionBlock|NftCancelAuctionBlock, action: Action):
    # dual-access via _dget: legacy NftCancelTradeData dataclass OR the
    # declarative specs/teleitem_auction.mch out{} dict (identical key names).
    action.source = _addr(_dget(block.data, 'owner'))
    action.destination = _addr(_dget(block.data, 'trade_contract'))
    action.asset_secondary = _addr(_dget(block.data, 'nft_address'))
    action.asset = _addr(_dget(block.data, 'nft_collection'))
    action.nft_transfer_data = {
        'marketplace_address': _addr(_dget(block.data, 'marketplace_address')),
    }
    action.accounts.append(action.asset_secondary)

def _fill_dedust_deposit_liquidity_action(block: DedustDepositLiquidity, action: Action):
    action.type='dex_deposit_liquidity'
    action.source = _addr(block.data["sender"])
    action.destination = _addr(block.data["pool_address"])
    action.destination_secondary = _addr(block.data["deposit_contract"])
    vault_excesses = []
    for excess in block.data["vault_excesses"]:
        vault_excesses.append({
            'asset': _addr(excess[0]),
            'amount': excess[1].value,
        })
    action.dex_deposit_liquidity_data = {
        "dex": block.data["dex"],
        "asset1": _addr(block.data["asset_1"]),
        "amount1": block.data["amount_1"].value if block.data["amount_1"] is not None else None,
        "asset2": _addr(block.data["asset_2"]),
        "amount2": block.data["amount_2"].value if block.data["amount_2"] is not None else None,
        "user_jetton_wallet_1": _addr(block.data["user_jetton_wallet_1"]),
        "user_jetton_wallet_2": _addr(block.data["user_jetton_wallet_2"]),
        "lp_tokens_minted": block.data["lp_tokens_minted"].value if block.data["lp_tokens_minted"] is not None else None,
        "target_asset_1": _addr(block.data["target_asset_1"]),
        "target_amount_1": block.data["target_amount_1"].value if block.data["target_amount_1"] is not None else None,
        "target_asset_2": _addr(block.data["target_asset_2"]),
        "target_amount_2": block.data["target_amount_2"].value if block.data["target_amount_2"] is not None else None,
        "vault_excesses": vault_excesses
    }

def _fill_dedust_deposit_liquidity_partial_action(block: DedustDepositLiquidityPartial, action: Action):
    action.type='dex_deposit_liquidity'
    action.source = _addr(block.data["sender"])
    action.destination_secondary = _addr(block.data["deposit_contract"])
    action.dex_deposit_liquidity_data = {
        "dex": block.data["dex"],
        "asset1": _addr(block.data["asset_1"]),
        "amount1": block.data["amount_1"].value if block.data["amount_1"] is not None else None,
        "asset2": _addr(block.data["asset_2"]),
        "amount2": block.data["amount_2"].value if block.data["amount_2"] is not None else None,
        "user_jetton_wallet_1": _addr(block.data["user_jetton_wallet_1"]),
        "user_jetton_wallet_2": _addr(block.data["user_jetton_wallet_2"]),
        "lp_tokens_minted": None,
        "target_asset_1": _addr(block.data["target_asset_1"]),
        "target_amount_1": block.data["target_amount_1"].value if block.data["target_amount_1"] is not None else None,
        "target_asset_2": _addr(block.data["target_asset_2"]),
        "target_amount_2": block.data["target_amount_2"].value if block.data["target_amount_2"] is not None else None,
    }

def _fill_jetton_mint_action(block: JettonMintBlock, action: Action):
    action.destination = _addr(block.data["to"])
    action.destination_secondary = _addr(block.data["to_jetton_wallet"])
    action.asset = _addr(block.data["asset"].jetton_address)
    action.amount = block.data["amount"].value if block.data["amount"] is not None else None
    action.value = block.data["ton_amount"].value if block.data["ton_amount"] is not None else None

def _fill_nominator_pool_deposit_action(block: NominatorPoolDepositBlock, action: Action):
    action.type = 'stake_deposit'
    action.source = _dget(block.data, 'source').as_str()
    action.destination = _dget(block.data, 'pool').as_str()
    action.amount = _dget(block.data, 'value').value
    action.staking_data = {
        'provider': 'nominator'
    }

def _fill_nominator_pool_withdraw_request_action(block: NominatorPoolWithdrawRequestBlock, action: Action):
    payout_amount = _dget(block.data, 'payout_amount')
    if payout_amount is None:
        action.type = 'stake_withdrawal_request'
    else:
        action.type = 'stake_withdrawal'
        action.amount = payout_amount.value
    action.staking_data = {
        'provider': 'nominator'
    }
    action.source = _dget(block.data, 'source').as_str()
    action.destination = _dget(block.data, 'pool').as_str()

def _fill_tick_tock_action(block: Block, action: Action):
    action.source = _addr(block.data['account'])

def _fill_evaa_supply_action(block: EvaaSupplyBlock, action: Action):
    data = block.data  # dict (declarative build) or EvaaSupplyData (legacy)
    action.source = _addr(_dget(data, 'sender'))
    action.source_secondary = _addr(_dget(data, 'sender_jetton_wallet'))
    action.destination = _addr(_dget(data, 'recipient'))
    action.destination_secondary = _addr(_dget(data, 'recipient_contract'))
    action.amount = _dget(data, 'amount')
    action.asset = _addr(_dget(data, 'asset'))
    action.success = _dget(data, 'is_success')
    if block.failed:
        action.success = False
    asset_id = _dget(data, 'asset_id')
    action.evaa_supply_data = {
        "is_ton": _dget(data, 'is_ton'),
        "asset_id": hex(asset_id) if asset_id is not None else None,
        "master": _addr(_dget(data, 'master')),
        "recipient_jetton_wallet": _addr(_dget(data, 'recipient_jetton_wallet')) if _dget(data, 'recipient_jetton_wallet') else None,
        "master_jetton_wallet": _addr(_dget(data, 'master_jetton_wallet')) if _dget(data, 'master_jetton_wallet') else None
    }

def _fill_evaa_withdraw_action(block: EvaaWithdrawBlock, action: Action):
    data = block.data  # dict (declarative build) or EvaaWithdrawData (legacy)
    action.source = _addr(_dget(data, 'owner'))
    action.destination = _addr(_dget(data, 'recipient'))
    action.destination_secondary = _addr(_dget(data, 'owner_contract'))
    action.amount = _dget(data, 'amount')
    action.asset = _addr(_dget(data, 'asset'))
    action.success = _dget(data, 'is_success')
    if block.failed:
        action.success = False
    asset_id = _dget(data, 'asset_id')
    action.evaa_withdraw_data = {
        "is_ton": _dget(data, 'is_ton'),
        "recipient_jetton_wallet": _addr(_dget(data, 'recipient_jetton_wallet')) if _dget(data, 'recipient_jetton_wallet') else None,
        "master_jetton_wallet": _addr(_dget(data, 'master_jetton_wallet')) if _dget(data, 'master_jetton_wallet') else None,
        "fail_reason": _dget(data, 'fail_reason'),
        "master": _addr(_dget(data, 'master')),
        "asset_id": hex(asset_id) if asset_id is not None else None,
    }


def _fill_evaa_liquidate_action(block: EvaaLiquidateBlock, action: Action):
    data = block.data  # dict (declarative build) or EvaaLiquidateData (legacy)
    action.source = _addr(_dget(data, 'liquidator'))
    action.destination = _addr(_dget(data, 'borrower'))
    action.destination_secondary = _addr(_dget(data, 'borrower_contract'))
    # collateral_asset_id is a 256-bit int, not a TON address; it's already
    # stored as hex in evaa_liquidate_data.asset_id
    action.amount = _dget(data, 'collateral_amount')
    action.success = _dget(data, 'is_success')
    collateral_asset_id = _dget(data, 'collateral_asset_id')
    action.evaa_liquidate_data = {
        'asset_id': hex(collateral_asset_id) if collateral_asset_id is not None else None,
        "fail_reason": _dget(data, 'fail_reason'),
        "debt_amount": _dget(data, 'debt_amount')
    }


def _fill_jvault_stake(block: JVaultStakeBlock, action: Action):
    action.source = _addr(_dget(block.data, 'sender'))
    action.source_secondary = _addr(_dget(block.data, 'sender_wallet'))
    action.asset = _addr(_dget(block.data, 'asset'))
    action.destination = _addr(_dget(block.data, 'staking_pool'))
    action.amount = _dget(block.data, 'staked_amount')
    action.jvault_stake_data = {
        "period": _dget(block.data, 'period'),
        "stake_wallet": _addr(_dget(block.data, 'stake_wallet')),
    }


def _fill_jvault_unstake(block: JVaultUnstakeBlock, action: Action):
    action.source = _addr(_dget(block.data, 'sender'))
    action.source_secondary = _addr(_dget(block.data, 'stake_wallet'))
    action.destination = _addr(_dget(block.data, 'staking_pool'))
    action.amount = _dget(block.data, 'unstaked_amount')
    action.opcode = _dget(block.data, 'exit_code')
    action.asset = _addr(_dget(block.data, 'asset'))
    action.asset2 = _addr(_dget(block.data, 'jvault_asset'))


def _fill_jvault_claim(block: JVaultClaimBlock, action: Action):
    action.source = _addr(_dget(block.data, 'sender'))
    action.source_secondary = _addr(_dget(block.data, 'stake_wallet'))
    action.destination = _addr(_dget(block.data, 'staking_pool'))
    action.jvault_claim_data = {
        "claimed_jettons": list(map(_addr, _dget(block.data, 'claimed_jettons'))),
        "claimed_amounts": _dget(block.data, 'claimed_amounts'),
    }


def _fill_jvault_unstake_request(block: JVaultUnstakeRequestBlock, action: Action):
    action.source = _addr(_dget(block.data, 'sender'))
    action.source_secondary = _addr(_dget(block.data, 'stake_wallet'))
    action.destination = _addr(_dget(block.data, 'staking_pool'))
    action.amount = _dget(block.data, 'requested_amount')
    action.asset = _addr(_dget(block.data, 'asset'))
    action.asset2 = _addr(_dget(block.data, 'jvault_asset'))
    action.opcode = _dget(block.data, 'exit_code')


def _fill_multisig_create_order(block: MultisigCreateOrderBlock, action: Action):
    action.source = _addr(_dget(block.data, 'created_by'))
    action.destination = _addr(_dget(block.data, 'multisig'))
    action.destination_secondary = _addr(_dget(block.data, 'order_contract_address'))
    action.multisig_create_order_data = {
        "query_id": _dget(block.data, 'query_id'),
        "order_seqno": _dget(block.data, 'order_seqno'),
        "is_created_by_signer": _dget(block.data, 'is_created_by_signer'),
        "is_signed_by_creator": _dget(block.data, 'creator_approved'),
        "creator_index": _dget(block.data, 'creator_index'),
        "expiration_date": _dget(block.data, 'expiration_date'),
        "order_boc": _dget(block.data, 'order_boc_str'),
    }
    action.accounts.extend(_dget(block.data, 'signers'))


def _fill_multisig_approve(block: MultisigApproveBlock, action: Action):
    action.source = _addr(_dget(block.data, 'signer'))
    action.destination = _addr(_dget(block.data, 'order'))
    action.success = _dget(block.data, 'success')
    action.multisig_approve_data = {
        "signer_index": _dget(block.data, 'signer_index'),
        "exit_code": _dget(block.data, 'exit_code'),
    }
    action.accounts.extend(_dget(block.data, 'signers'))


def _fill_multisig_execute(block: MultisigExecuteBlock, action: Action):
    action.source = _addr(_dget(block.data, 'order_contract_address'))
    action.destination = _addr(_dget(block.data, 'multisig'))
    action.success = _dget(block.data, 'success')
    action.multisig_execute_data = {
        "query_id": _dget(block.data, 'query_id'),
        "order_seqno": _dget(block.data, 'order_seqno'),
        "expiration_date": _dget(block.data, 'expiration_date'),
        "approvals_num": _dget(block.data, 'approvals_num'),
        "signers_hash": _dget(block.data, 'signers_hash_str'),
        "order_boc": _dget(block.data, 'order_boc_str'),
    }
    action.accounts.extend(_dget(block.data, 'signers'))


def _fill_vesting_send_message(block: VestingSendMessageBlock, action: Action):
    # dual-access via _dget: legacy VestingSendMessageData dataclass OR the
    # declarative vesting.mch build's dict (both carry identical field names).
    action.source = _addr(_dget(block.data, 'sender'))
    action.destination = _addr(_dget(block.data, 'vesting'))
    action.destination_secondary = _addr(
        _dget(block.data, 'message_destination')
    )  # where the msg was sent to
    action.amount = _dget(block.data, 'message_value').value  # the value of the msg
    action.success = _dget(block.data, 'success')  # whether the message was actually sent
    action.vesting_send_message_data = {
        "query_id": _dget(block.data, 'query_id'),
        "message_boc": _dget(block.data, 'message_boc_str'),
    }


def _fill_vesting_add_whitelist(block: VestingAddWhiteListBlock, action: Action):
    # dual-access via _dget: legacy VestingAddWhiteListData dataclass OR the
    # declarative vesting.mch build's dict (identical field names).
    d = block.data
    action.source = _addr(_dget(d, 'adder'))
    action.destination = _addr(_dget(d, 'vesting'))
    action.vesting_add_whitelist_data = {
        "query_id": _dget(d, 'query_id'),
        "accounts_added": list(map(_addr, _dget(d, 'accounts_added'))),
    }

def _fill_tonco_deploy_pool(block: ToncoDeployPoolBlock, action: Action):
    # dual-access via _dget: legacy ToncoDeployPoolData dataclass OR the
    # declarative tonco_liquidity.mch build's dict (identical field names).
    d = block.data
    action.success = _dget(d, 'success')
    action.source = _addr(_dget(d, 'deployer'))
    action.destination = _addr(_dget(d, 'router'))
    action.destination_secondary = _addr(_dget(d, 'pool'))
    action.tonco_deploy_pool_data = {
        "jetton0_router_wallet": _addr(_dget(d, 'jetton0_router_wallet')),
        "jetton1_router_wallet": _addr(_dget(d, 'jetton1_router_wallet')),
        "jetton0_minter": _addr(_dget(d, 'jetton0_minter')),
        "jetton1_minter": _addr(_dget(d, 'jetton1_minter')),
        "tick_spacing": _dget(d, 'tick_spacing'),
        "initial_price_x96": _dget(d, 'initial_price_x96'),
        "protocol_fee": _dget(d, 'protocol_fee'),
        "lp_fee_base": _dget(d, 'lp_fee_base'),
        "lp_fee_current": _dget(d, 'lp_fee_current'),
        "pool_active": _dget(d, 'pool_active'),
    }

def _fill_tgbtc_mint_action(block: TgBTCMintBlock, action: Action):
    # dual-access via _dget: legacy TgBTCMintData dataclass OR the declarative
    # tgbtc.mch build's dict (identical field names; amount stays a raw int).
    action.type = 'tgbtc_mint'
    if _dget(block.data, 'crippled'):
        action.type += '_fallback'
    action.source = _addr(_dget(block.data, 'sender'))
    action.destination = _addr(_dget(block.data, 'recipient'))
    action.amount = _dget(block.data, 'amount')
    action.asset = _addr(_dget(block.data, 'asset'))
    action.success = _dget(block.data, 'success')
    # bitcoin txid is not a TON address — pgton tonaddr columns reject it
    action.extra = {"btc_txid": _dget(block.data, 'bitcoin_txid')}
    action.source_secondary = _addr(_dget(block.data, 'teleport_contract'))
    action.destination_secondary = _addr(_dget(block.data, 'recipient_wallet'))


def _fill_tgbtc_burn_action(block: TgBTCBurnBlock, action: Action):
    # dual-access via _dget: legacy TgBTCBurnData dataclass OR the declarative
    # tgbtc.mch build's dict (identical field names).
    d = block.data
    action.type = 'tgbtc_burn'
    if _dget(d, 'crippled'):
        action.type += '_fallback'
    action.source = _addr(_dget(d, 'sender'))
    action.source_secondary = _addr(_dget(d, 'jetton_wallet'))
    action.destination = _addr(_dget(d, 'pegout_address'))
    action.amount = _value(_dget(d, 'amount'))
    action.asset = _addr(_dget(d, 'asset'))


def _fill_tgbtc_new_key_action(block: TgBTCNewKeyBlock, action: Action):
    d = block.data
    action.type = 'tgbtc_new_key'
    if _dget(d, 'crippled'):
        action.type += '_fallback'
    action.source = _addr(_dget(d, 'teleport_contract'))
    # raw pubkey hex is not a TON address — pgton tonaddr columns reject it
    action.extra = {"pubkey": _dget(d, 'pubkey')}
    action.destination = _addr(_dget(d, 'coordinator_contract'))
    action.destination_secondary = _addr(_dget(d, 'pegout_address'))
    # amount is a RAW int on this action type, not an Amount
    action.amount = _dget(d, 'amount')
    action.value = _dget(d, 'timestamp')

def _fill_tgbtc_dkg_log_action(block: TgBTCDkgLogBlock, action: Action):
    d = block.data
    action.type = 'tgbtc_dkg_log_fallback'
    action.source = _addr(_dget(d, 'coordinator_contract'))
    # raw pubkey hex is not a TON address — pgton tonaddr columns reject it
    action.extra = {"pubkey": _dget(d, 'internal_pubkey')}
    action.value = _dget(d, 'timestamp')


def _fill_tonco_deposit_liquidity_action(block: ToncoDepositLiquidityBlock, action: Action):
    # `data` is the legacy ToncoDepositLiquidityData dataclass OR the declarative
    # mch build's dict (tonco_liquidity.mch) — read both via _dget.
    d = block.data
    action.type = 'dex_deposit_liquidity'
    action.source = _addr(_dget(d, 'sender'))
    action.source_secondary = _addr(_dget(d, 'sender_wallet_1') or _dget(d, 'sender_wallet_2'))
    action.destination = _addr(_dget(d, 'pool'))
    action.destination_secondary = _addr(_dget(d, 'account_contract'))
    vault_excesses = []
    if _dget(d, 'excesses'):
        for excess in _dget(d, 'excesses'):
            vault_excesses.append({
                'asset': _addr(excess[0]),
                'amount': excess[1].value,
            })
    actual_asset_1 = None
    actual_amount_1 = None
    actual_asset_2 = None
    actual_amount_2 = None
    for (amt, asset) in [(_dget(d, 'amount_1'), _dget(d, 'asset_1')), (_dget(d, 'amount_2'), _dget(d, 'asset_2'))]:
        if amt is None:
            continue
        if actual_amount_1 is None:
            actual_amount_1 = amt
            actual_asset_1 = asset
        else:
            actual_amount_2 = amt
            actual_asset_2 = asset
    action.dex_deposit_liquidity_data = {
        "dex": "tonco",
        "amount1": actual_amount_1.value if actual_amount_1 else None,
        "amount2": actual_amount_2.value if actual_amount_2 else None,
        "asset1": _addr(actual_asset_1),
        "asset2": _addr(actual_asset_2),
        "user_jetton_wallet_1": _addr(_dget(d, 'sender_wallet_1')),
        "user_jetton_wallet_2": _addr(_dget(d, 'sender_wallet_2')),
        "lp_tokens_minted": _dget(d, 'lp_tokens_minted').value if _dget(d, 'lp_tokens_minted') else None,
        "tick_lower": _dget(d, 'tick_lower'),
        "tick_upper": _dget(d, 'tick_upper'),
        "nft_index": _dget(d, 'nft_index'),
        "nft_address": _addr(_dget(d, 'nft_address')),
        "target_amount_1": _dget(d, 'position_amount_1').value,
        "target_amount_2": _dget(d, 'position_amount_2').value,
        "target_asset_1": _addr(_dget(d, 'asset_1')),
        "target_asset_2": _addr(_dget(d, 'asset_2')),
        "vault_excesses": vault_excesses,
    }

def _fill_coffee_create_vault(block: CoffeeCreateVaultBlock, action: Action):
    action.source = _addr(_dget(block.data, 'sender'))
    action.destination = _addr(_dget(block.data, 'vault'))
    action.asset = _addr(_dget(block.data, 'asset'))
    action.value = _value(_dget(block.data, 'amount'))

def _fill_coffee_create_pool_creator(block: CoffeeCreatePoolCreatorBlock, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'sender'))
    action.source_secondary = _addr(_dget(d, 'sender_jetton_wallet'))
    action.destination = _addr(_dget(d, 'deposit_recipient'))
    action.destination_secondary = _addr(_dget(d, 'pool_creator_contract'))
    action.asset = _addr(_dget(d, 'provided_asset'))
    action.asset2 = _addr(_dget(d, 'pool_first'))
    action.asset2_secondary = _addr(_dget(d, 'pool_second'))
    action.amount = _dget(d, 'amount').value

def _fill_coffee_create_pool(block: CoffeeCreatePoolBlock, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'source'))
    action.source_secondary = _addr(_dget(d, 'source_jetton_wallet'))
    action.amount = _dget(d, 'amount').value
    action.asset = _addr(_dget(d, 'asset_1'))
    action.asset2 = _addr(_dget(d, 'asset_2'))
    action.destination = _addr(_dget(d, 'pool'))
    action.destination_secondary = _addr(_dget(d, 'pool_creator_contract'))
    action.coffee_create_pool_data = {
        "amount_1": _value(_dget(d, 'amount_1')),
        "amount_2": _value(_dget(d, 'amount_2')),
        "initiator_1": _addr(_dget(d, 'initiator_1')),
        "initiator_2": _addr(_dget(d, 'initiator_2')),
        "provided_asset": _addr(_dget(d, 'provided_asset')),
        "lp_tokens_minted": _value(_dget(d, 'lp_tokens_minted')),
    }

def _fill_coffee_mev_protect_hold_funds(block: Block, action: Action):
    action.source = _addr(block.data['sender'])
    action.source_secondary = _addr(block.data['sender_wallet'])
    action.destination = _addr(block.data['mev_contract'])
    action.destination_secondary = _addr(block.data['mev_contract_wallet'])
    action.asset = _addr(block.data['asset'])
    action.amount = _value(block.data['amount'])

def _fill_coffee_staking_deposit(block: CoffeeStakingDepositBlock, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'source'))
    action.source_secondary = _addr(_dget(d, 'user_jetton_wallet'))
    action.destination = _addr(_dget(d, 'pool'))
    action.destination_secondary = _addr(_dget(d, 'pool_jetton_wallet'))
    action.asset = _addr(_dget(d, 'asset'))
    action.amount = _value(_dget(d, 'value'))
    action.coffee_staking_deposit_data = {
        "minted_item_address": _addr(_dget(d, 'minted_item_address')),
        "minted_item_index": _dget(d, 'minted_item_index'),
    }

def _fill_coffee_staking_withdraw(block: CoffeeStakingWithdrawBlock, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'source'))
    action.source_secondary = _addr(_dget(d, 'user_jetton_wallet'))
    action.destination = _addr(_dget(d, 'pool'))
    action.destination_secondary = _addr(_dget(d, 'pool_jetton_wallet'))
    action.asset = _addr(_dget(d, 'asset'))
    action.amount = _value(_dget(d, 'amount'))
    action.coffee_staking_withdraw_data = {
        "nft_address": _addr(_dget(d, 'nft_address')),
        "nft_index": _dget(d, 'nft_index'),
        "points": _dget(d, 'points'),
    }

def _fill_coffee_staking_claim_rewards(block: CoffeeStakingClaimRewardsBlock, action: Action):
    # don't store admin since it's always the same highload
    #  and we don't have a basic field for it
    d = block.data
    action.source = _addr(_dget(d, 'pool'))
    action.source_secondary = _addr(_dget(d, 'pool_jetton_wallet'))
    action.destination = _addr(_dget(d, 'recipient'))
    action.destination_secondary = _addr(_dget(d, 'recipient_jetton_wallet'))
    action.asset = _addr(_dget(d, 'asset'))
    action.amount = _value(_dget(d, 'amount'))


def _fill_cocoon_worker_payout_action(block, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'proxy_contract'))
    action.source_secondary = _addr(_dget(d, 'worker_contract'))
    action.destination = _addr(_dget(d, 'worker_owner'))
    action.amount = _value(_dget(d, 'payout_amount'))
    action.cocoon_worker_payout_data = {
        'payout_type': _dget(d, 'payout_type'),
        'query_id': _dget(d, 'query_id'),
        'new_tokens': _dget(d, 'new_tokens'),
        'worker_state': _dget(d, 'worker_state'),
        'worker_tokens': _dget(d, 'worker_tokens'),
    }


def _fill_cocoon_proxy_payout_action(block, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'proxy_contract'))
    action.destination = _addr(_dget(d, 'proxy_owner'))
    action.destination_secondary = _addr(_dget(d, 'excesses_recipient'))
    action.cocoon_proxy_payout_data = {
        'query_id': _dget(d, 'query_id'),
    }


def _fill_cocoon_proxy_charge_action(block, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'proxy_contract'))
    action.destination = _addr(_dget(d, 'client_contract'))
    action.amount = 0  # no actual transfer
    action.cocoon_proxy_charge_data = {
        'query_id': _dget(d, 'query_id'),
        'new_tokens_used': _dget(d, 'new_tokens_used'),
        'expected_address': _dget(d, 'expected_address'),
    }


def _fill_cocoon_client_top_up_action(block, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'sender'))
    action.destination = _addr(_dget(d, 'client_contract'))
    action.destination_secondary = _addr(_dget(d, 'proxy_contract'))
    action.amount = _value(_dget(d, 'top_up_amount'))
    action.cocoon_client_top_up_data = {
        'query_id': _dget(d, 'query_id'),
    }


def _fill_cocoon_register_proxy_action(block, action: Action):
    d = block.data
    action.destination = _addr(_dget(d, 'root_contract'))
    action.cocoon_register_proxy_data = {
        'query_id': _dget(d, 'query_id'),
    }


def _fill_cocoon_unregister_proxy_action(block, action: Action):
    d = block.data
    action.destination = _addr(_dget(d, 'root_contract'))
    action.cocoon_unregister_proxy_data = {
        'query_id': _dget(d, 'query_id'),
        'seqno': _dget(d, 'seqno'),
    }


def _fill_cocoon_client_register_action(block, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'owner'))
    action.destination = _addr(_dget(d, 'client_contract'))
    action.cocoon_client_register_data = {
        'query_id': _dget(d, 'query_id'),
        'nonce': _dget(d, 'nonce'),
    }


def _fill_cocoon_client_change_secret_hash_action(block, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'owner'))
    action.destination = _addr(_dget(d, 'client_contract'))
    action.cocoon_client_change_secret_hash_data = {
        'query_id': _dget(d, 'query_id'),
        'new_secret_hash': hex(int(_dget(d, 'new_secret_hash')))[2:],
    }


def _fill_cocoon_client_request_refund_action(block, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'owner'))
    action.destination = _addr(_dget(d, 'client_contract'))
    action.cocoon_client_request_refund_data = {
        'query_id': _dget(d, 'query_id'),
        'via_wallet': _dget(d, 'via_wallet'),
    }


def _fill_cocoon_grant_refund_action(block, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'proxy_contract'))
    action.source_secondary = _addr(_dget(d, 'client_contract'))
    action.destination = _addr(_dget(d, 'refund_recipient'))
    action.amount = _value(_dget(d, 'payout_amount'))
    action.cocoon_grant_refund_data = {
        'query_id': _dget(d, 'query_id'),
        'new_tokens_used': _dget(d, 'new_tokens_used'),
        'expected_address': _dget(d, 'expected_address'),
    }


def _fill_cocoon_client_increase_stake_action(block, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'owner'))
    action.destination = _addr(_dget(d, 'client_contract'))
    action.amount = _value(_dget(d, 'new_stake'))
    action.cocoon_client_increase_stake_data = {
        'query_id': _dget(d, 'query_id'),
        'new_stake': _value(_dget(d, 'new_stake')),
    }


def _fill_cocoon_client_withdraw_action(block, action: Action):
    d = block.data
    action.source = _addr(_dget(d, 'owner'))
    action.destination = _addr(_dget(d, 'client_contract'))
    action.amount = _value(_dget(d, 'withdraw_amount'))
    action.cocoon_client_withdraw_data = {
        'query_id': _dget(d, 'query_id'),
        'withdraw_amount': _value(_dget(d, 'withdraw_amount')),
    }


def _packet_dict(packet_data):
    # Declarative build emits packet_data as a plain dict (record literal); the
    # legacy build cores construct a LayerZeroPacketData dataclass (receive
    # builds a dict already). Normalize to a dict.
    if packet_data is None or isinstance(packet_data, dict):
        return packet_data
    return packet_data.__dict__


def _fill_layerzero_send_action(data: LayerZeroSendData, action: Action):
    # use `data` instead of `block`, because thus `_fill_layerzero_send_action`
    # may be easily called from `_fill_layerzero_send_tokens_action`.
    # dual-access via _dget: legacy LayerZeroSendData dataclass OR the
    # declarative build's dict.
    action.source = _addr(_dget(data, 'initiator'))  # initiator goes to source
    action.type = 'layerzero_send'
    action.layerzero_send_data = {
        "send_request_id": _dget(data, 'send_request_id'),
        "msglib_manager": _dget(data, 'msglib_manager'),
        "msglib": _dget(data, 'msglib'),
        "uln": _addr(_dget(data, 'uln')),
        "native_fee": _dget(data, 'native_fee'),
        "zro_fee": _dget(data, 'zro_fee'),
        "endpoint": _addr(_dget(data, 'endpoint')),
        "channel": _addr(_dget(data, 'channel'))
    }
    # fields names are identical and no _addr() needed
    action.layerzero_packet_data = _packet_dict(_dget(data, 'packet_data'))

def _fill_layerzero_send_tokens_action(block: LayerZeroSendTokensBlock, action: Action):
    # fill basic transfer data
    action.source_secondary = _addr(_dget(block.data, 'sender_wallet'))
    action.destination = _addr(_dget(block.data, 'oapp'))
    action.destination_secondary = _addr(_dget(block.data, 'oapp_wallet'))
    action.amount = _value(_dget(block.data, 'amount'))
    action.asset = _addr(_dget(block.data, 'asset'))
    # fill data related to basic send
    _fill_layerzero_send_action(_dget(block.data, 'layerzero_send_data'), action)
    # overwrite some fields
    action.type = 'layerzero_send_tokens'
    action.source = _addr(_dget(block.data, 'sender'))

def _fill_layerzero_receive_action(block: LayerZeroReceiveBlock, action: Action):
    action.source = _addr(_dget(block.data, 'sender'))
    action.destination = _addr(_dget(block.data, 'oapp'))
    action.destination_secondary = _addr(_dget(block.data, 'channel'))
    action.layerzero_packet_data = _packet_dict(_dget(block.data, 'packet_data'))

def _fill_layerzero_commit_packet_action(block: LayerZeroCommitPacketBlock, action: Action):
    action.source = _addr(_dget(block.data, 'sender'))
    action.source_secondary = _addr(_dget(block.data, 'endpoint'))
    action.destination = _addr(_dget(block.data, 'uln'))
    action.destination_secondary = _addr(_dget(block.data, 'uln_connection'))
    action.asset = _addr(_dget(block.data, 'channel'))
    action.asset_secondary = _addr(_dget(block.data, 'msglib_connection'))
    action.layerzero_packet_data = _packet_dict(_dget(block.data, 'packet_data'))

def _fill_layerzero_dvn_verify_action(block: LayerZeroDvnVerifyBlock, action: Action):
    action.source = _addr(_dget(block.data, 'sender'))
    action.layerzero_dvn_verify_data = {
        "nonce": _dget(block.data, 'nonce'),
        "status": _dget(block.data, 'status'),
        "dvn": _addr(_dget(block.data, 'dvn')),
        "proxy": _addr(_dget(block.data, 'proxy')),
        "uln": _addr(_dget(block.data, 'uln')),
        "uln_connection": _addr(_dget(block.data, 'uln_connection')),
    }

def _fill_dns_release(block: DnsReleaseBlock, action: Action):
    data = block.data
    action.source = _addr(_dget(data, 'source'))
    action.destination = _addr(_dget(data, 'nft_address'))
    action.asset = _addr(_dget(data, 'nft_collection'))
    action.nft_transfer_data = {
        'query_id': _dget(data, 'query_id'),
        'nft_item_index': _dget(data, 'nft_index'),
    }
    action.value = _value(_dget(data, 'value'))

def _fill_ethena_withdrawal_request(block: EthenaWithdrawalRequestBlock, action: Action):
    # dual-access via _dget: legacy EthenaWithdrawalRequestData dataclass OR the
    # declarative ethena.mch build's dict (identical field names).
    d = block.data
    action.type = 'stake_withdrawal_request'
    action.source = _addr(_dget(d, 'source'))
    action.source_secondary = _addr(_dget(d, 'source_wallet'))
    action.destination = _addr(_dget(d, 'pool'))
    action.asset = _addr(_dget(d, 'asset'))
    action.amount = _value(_dget(d, 'amount'))
    action.staking_data = {
        "provider": "ethena",
        "tokens_minted": _value(_dget(d, 'ts_usde_amount'))
    }

def _fill_ethena_deposit_action(block: EthenaDepositBlock, action: Action):
    action.type = 'stake_deposit'
    action.source = _addr(_dget(block.data, 'source'))
    action.source_secondary = _addr(_dget(block.data, 'user_jetton_wallet'))
    action.destination = _addr(_dget(block.data, 'pool'))
    action.amount = _value(_dget(block.data, 'value'))
    action.asset = _addr(_dget(block.data, 'asset'))
    action.asset2 = _addr(_dget(block.data, 'source_asset'))
    action.staking_data = {
        'provider': 'ethena',
        'tokens_minted': _value(_dget(block.data, 'tokens_minted'))
    }


def _fill_change_wallet_key_action(block: ChangeWalletKeyBlock, action: Action):
    action.source = _addr(block.data['source'])
    action.destination = _addr(block.data['destination'])
    action.value = _value(block.data['value'])
    action.extra = {
        'new_public_key': block.data['new_public_key'],
        'rotation_signature': block.data['rotation_signature'],
        'encrypted_old_private_key': block.data['encrypted_old_private_key'],
    }


def _fill_nft_escrow_action(block: Block, action: Action):
    action.source = _addr(block.data['source'])
    action.destination = _addr(block.data['destination'])
    action.amount = _value(block.data['amount'])
    action.asset = _addr(block.data['nft_collection'])
    action.asset_secondary = _addr(block.data['nft_address'])
    action.nft_listing_data = {'nft_item_index': block.data['nft_index']}
    if 'full_price' in block.data:
        action.nft_listing_data['full_price'] = _value(block.data['full_price'])
    if 'fee_amount' in block.data:
        action.nft_listing_data['marketplace_fee'] = _value(block.data['fee_amount'])
        action.nft_listing_data['marketplace_fee_address'] = _addr(block.data['fee_address'])


def _fill_nft_escrow_purchase_action(block: Block, action: Action):
    action.source = _addr(block.data['source'])
    action.destination = _addr(block.data['destination'])
    action.source_secondary = _addr(block.data['escrow'])
    action.destination_secondary = _addr(block.data['buyer'])
    action.amount = _value(block.data['amount'])
    action.asset = _addr(block.data['nft_collection'])
    action.asset_secondary = _addr(block.data['nft_address'])
    action.nft_transfer_data = {
        'query_id': block.data['query_id'],
        'nft_item_index': block.data['nft_index'],
        'price': _value(block.data['price']),
    }
    action.nft_listing_data = {
        'marketplace_fee': _value(block.data['fee_amount']),
        'marketplace_fee_address': _addr(block.data['fee_address']),
    }


def _fill_gasless_request_action(block: Block, action: Action):
    action.source = _addr(block.data['source'])
    action.destination = _addr(block.data['destination'])
    action.value = _value(block.data['value'])


# noinspection PyCompatibility,PyTypeChecker
def block_to_action(block: Block, trace_id: str, trace: Trace) -> Action:
    if trace is None:
        raise ValueError("Trace is required to build action finality")
    action = _base_block_to_action(block, trace_id, trace.finality)
    action.trace_end_lt = trace.end_lt
    action.trace_end_utime = trace.end_utime
    action.trace_external_hash = trace.external_hash
    action.trace_external_hash_norm = trace.external_hash_norm
    action.trace_mc_seqno_end = trace.mc_seqno_end
    match block.btype:
        case 'call_contract' | 'contract_deploy':
            _fill_call_contract_action(block, action)
        case 'ton_transfer':
            _fill_ton_transfer_action(block, action)
        case "nominator_pool_deposit":
            _fill_nominator_pool_deposit_action(block, action)
        case "nominator_pool_withdraw_request":
            _fill_nominator_pool_withdraw_request_action(block, action)
        case "dedust_deposit_liquidity":
            _fill_dedust_deposit_liquidity_action(block, action)
        case "coffee_deposit_liquidity":
            _fill_dedust_deposit_liquidity_action(block, action)  # use dedust's filler
        case "dedust_deposit_liquidity_partial":
            _fill_dedust_deposit_liquidity_partial_action(block, action)
        case "tonco_deposit_liquidity":
            _fill_tonco_deposit_liquidity_action(block, action)
        case "jetton_transfer":
            _fill_jetton_transfer_action(block, action)
        case 'nft_transfer':
            _fill_nft_transfer_action(block, action)
        case 'nft_mint':
            _fill_nft_mint_action(block, action)
        case 'nft_put_on_sale':
            _fill_nft_put_on_sale_action(block, action)
        case 'nft_put_on_auction' | 'teleitem_start_auction':
            _fill_nft_put_on_auction_action(block, action)
        case 'jetton_burn':
            _fill_jetton_burn_action(block, action)
        case "jetton_mint":
            _fill_jetton_mint_action(block, action)
        case "jetton_swap":
            _fill_jetton_swap_action(block, action)
        case 'change_dns':
            _fill_change_dns_record_action(block, action)
        case 'delete_dns':
            _fill_delete_dns_record_action(block, action)
        case 'renew_dns':
            _fill_dns_renew_action(block, action)
        case "tonstakers_deposit":
            _fill_tonstakers_deposit_action(block, action)
        case "tonstakers_withdraw_request":
            _fill_tonstakers_withdraw_request_action(block, action)
        case "tonstakers_withdraw":
            _fill_tonstakers_withdraw_action(block, action)
        case "subscribe":
            _fill_subscribe_action(block, action)
        case 'dex_deposit_liquidity':
            _fill_dex_deposit_liquidity(block, action)
        case 'dedust_v2_deposit_liquidity':
            _fill_dedust_v2_deposit_liquidity(block, action)
        case 'dedust_v2_deposit_liquidity_partial':
            _fill_dedust_v2_deposit_liquidity_partial(block, action)
        case 'dedust_v2_claim_fees':
            _fill_dedust_v2_claim_fees(block, action)
        case 'dedust_v2_claim_reward':
            _fill_dedust_v2_claim_reward(block, action)
        case 'dex_withdraw_liquidity':
            _fill_dex_withdraw_liquidity(block, action)
        case 'unsubscribe':
            _fill_unsubscribe_action(block, action)
        case 'election_deposit' | 'election_recover':
            _fill_election_action(block, action)
        case 'auction_bid':
            _fill_auction_bid_action(block, action)
        case 'jvault_unstake':
            _fill_jvault_unstake(block, action)
        case 'jvault_stake':
            _fill_jvault_stake(block, action)
        case 'jvault_claim':
            _fill_jvault_claim(block, action)
        case 'jvault_unstake_request':
            _fill_jvault_unstake_request(block, action)
        case 'ethena_withdrawal_request':
            _fill_ethena_withdrawal_request(block, action)
        case 'ethena_deposit':
            _fill_ethena_deposit_action(block, action)
        case 'multisig_create_order':
            _fill_multisig_create_order(block, action)
        case 'multisig_approve':
            _fill_multisig_approve(block, action)
        case 'multisig_execute':
            _fill_multisig_execute(block, action)
        case 'nft_discovery':
            _fill_nft_discovery_action(block, action)
        case 'evaa_supply':
            _fill_evaa_supply_action(block, action)
        case 'evaa_withdraw':
            _fill_evaa_withdraw_action(block, action)
        case 'evaa_liquidate':
            _fill_evaa_liquidate_action(block, action)
        case 'vesting_send_message':
            _fill_vesting_send_message(block, action)
        case 'vesting_add_whitelist':
            _fill_vesting_add_whitelist(block, action)
        case 'tonco_deploy_pool':
            _fill_tonco_deploy_pool(block, action)
        case 'tgbtc_mint':
            _fill_tgbtc_mint_action(block, action)
        case 'tgbtc_burn':
            _fill_tgbtc_burn_action(block, action)
        case 'tgbtc_new_key':
            _fill_tgbtc_new_key_action(block, action)
        case 'tgbtc_dkg_log':
            _fill_tgbtc_dkg_log_action(block, action)
        case 'tick_tock':
            _fill_tick_tock_action(block, action)
        case 'tonco_withdraw_liquidity':
            _fill_tonco_withdraw_liquidity(block, action)
        case 'layerzero_send':
            _fill_layerzero_send_action(block.data, action) # data here, not block
        case 'layerzero_send_tokens':
            _fill_layerzero_send_tokens_action(block, action)
        case 'layerzero_receive':
            _fill_layerzero_receive_action(block, action)
        case 'layerzero_commit_packet':
            _fill_layerzero_commit_packet_action(block, action)
        case 'layerzero_dvn_verify':
            _fill_layerzero_dvn_verify_action(block, action)
        case 'coffee_create_vault':
            _fill_coffee_create_vault(block, action)
        case 'coffee_create_pool_creator':
            _fill_coffee_create_pool_creator(block, action)
        case 'coffee_create_pool':
            _fill_coffee_create_pool(block, action)
        case 'coffee_mev_protect_hold_funds':
            _fill_coffee_mev_protect_hold_funds(block, action)
        case 'coffee_staking_deposit':
            _fill_coffee_staking_deposit(block, action)
        case 'coffee_staking_withdraw':
            _fill_coffee_staking_withdraw(block, action)
        case 'coffee_staking_claim_rewards':
            _fill_coffee_staking_claim_rewards(block, action)
        case 'cocoon_worker_payout':
            _fill_cocoon_worker_payout_action(block, action)
        case 'cocoon_proxy_payout':
            _fill_cocoon_proxy_payout_action(block, action)
        case 'cocoon_proxy_charge':
            _fill_cocoon_proxy_charge_action(block, action)
        case 'cocoon_client_top_up':
            _fill_cocoon_client_top_up_action(block, action)
        case 'cocoon_register_proxy':
            _fill_cocoon_register_proxy_action(block, action)
        case 'cocoon_unregister_proxy':
            _fill_cocoon_unregister_proxy_action(block, action)
        case 'cocoon_client_register':
            _fill_cocoon_client_register_action(block, action)
        case 'cocoon_client_change_secret_hash':
            _fill_cocoon_client_change_secret_hash_action(block, action)
        case 'cocoon_client_request_refund':
            _fill_cocoon_client_request_refund_action(block, action)
        case 'cocoon_grant_refund':
            _fill_cocoon_grant_refund_action(block, action)
        case 'cocoon_client_increase_stake':
            _fill_cocoon_client_increase_stake_action(block, action)
        case 'cocoon_client_withdraw':
            _fill_cocoon_client_withdraw_action(block, action)
        case 'nft_purchase' | 'dns_purchase':
            _fill_nft_purchase_action(block, action)
        case 'auction_outbid':
            _fill_auction_outbid_action(block, action)
        case 'nft_cancel_sale' | 'nft_cancel_auction' | 'nft_finish_auction' | 'teleitem_cancel_auction':
            _fill_cancel_nft_trade_action(block, action)
        case 'dns_release':
            _fill_dns_release(block, action)
        case 'change_wallet_key':
            _fill_change_wallet_key_action(block, action)
        case 'create_pq_keys':
            action.source = _addr(block.data['source'])
            action.destination = _addr(block.data['destination'])
            action.value = _value(block.data['value'])
            action.extra = block.data['extra']
        case 'gasless_request':
            _fill_gasless_request_action(block, action)
        case 'nft_offer_create' | 'nft_offer_cancel' | 'nft_offer_expire' | 'nft_offer_signed_cancel':
            _fill_nft_escrow_action(block, action)
        case 'nft_offer_accept':
            _fill_nft_escrow_purchase_action(block, action)
        # The NFT's history lists every sale action, also a price change that has no NFT transaction.
        case 'nft_fixed_sale_create' | 'nft_fixed_sale_update' | 'nft_fixed_sale_cancel':
            _fill_nft_escrow_action(block, action)
            action.accounts.append(action.asset_secondary)
        case 'nft_fixed_sale_purchase':
            _fill_nft_escrow_purchase_action(block, action)
            action.accounts.append(action.asset_secondary)
        case 'nft_update_sale':
            _fill_sale_update_action(block, action)
        case _:
            logger.warning(f"Unknown block type {block.btype} for trace {trace_id}")
    # Fill accounts
    action.accounts.append(action.source)
    action.accounts.append(action.source_secondary)
    if not block.is_ghost_block:
        action.accounts.append(action.destination)
        action.accounts.append(action.destination_secondary)
    # Anyone can list an NFT for any seller, so the seller is in accounts only through a transaction of their own.
    if block.btype == 'nft_fixed_sale_create':
        action.destination_secondary = _addr(block.data['seller'])

    # Fill extended tx hashes
    extended_tx_hashes = set(action.tx_hashes)
    if block.initiating_event_node is not None:
        extended_tx_hashes.add(block.initiating_event_node.get_tx_hash())
        if not block.initiating_event_node.is_tick_tock:
            acc = block.initiating_event_node.message.transaction.account
            if acc not in action.accounts:
                logging.debug(f"Initiating transaction ({block.initiating_event_node.get_tx_hash()}) account not in accounts. Trace id: {trace_id}. Action id: {action.action_id}")
            action.accounts.append(acc)
    action.tx_hashes = list(extended_tx_hashes)

    action.accounts = list(set(a for a in action.accounts if a is not None))
    return action


v1_ops = [
    'call_contract',
    'contract_deploy',
    'jetton_burn',
    'tick_tock',
    'jetton_transfer',
    'nft_transfer',
    'nft_mint',
    'jetton_mint',
    'ton_transfer',
    'stake_deposit',
    'stake_withdrawal',
    'stake_withdrawal_request',
    'dex_deposit_liquidity',
    'jetton_swap',
    'change_dns',
    'delete_dns',
    'renew_dns',
    'subscribe',
    'dex_withdraw_liquidity',
    'unsubscribe',
    'election_deposit',
    'election_recover',
    'auction_bid',
    'nominator_pool_deposit',
    'nominator_pool_withdraw_request',
    'dedust_deposit_liquidity',
    'dedust_deposit_liquidity_partial',
    'dedust_v2_deposit_liquidity',
    'dedust_v2_deposit_liquidity_partial',
    'tonstakers_deposit',
    'tonstakers_withdraw_request',
    'tonstakers_withdraw',
    'ethena_withdrawal_request',
    'ethena_deposit',
    'tonco_deposit_liquidity',
    'tonco_withdraw_liquidity',
    'coffee_deposit_liquidity',
    'change_wallet_key',
    'gasless_request'
]

def serialize_blocks(blocks: list[Block], trace_id, trace: Trace, parent_acton_id = None,
                    serialize_child_actions=True, gasless_request_ids=None) -> tuple[list[Action], str]:
    actions = []
    action_ids = []
    state = 'ok'
    if trace is None:
        raise ValueError("Trace is required to serialize blocks")
    if gasless_request_ids is None:
        # built once from the flat block list - the recursive calls below get it passed down,
        # they only see the children of a single block and would compute an empty map
        gasless_request_ids = _build_gasless_request_ids(blocks)
    for block in blocks:
        if block.btype != 'root':
            if block.btype == 'call_contract' and block.event_nodes[0].message.destination is None:
                continue
            if block.btype == 'empty':
                continue
            if block.btype == 'call_contract' and block.event_nodes[0].message.source is None:
                continue
            if block.broken:
                state = 'broken'
            action = block_to_action(block, trace_id, trace)
            if parent_acton_id is not None and action.action_id == parent_acton_id:
                continue
            _set_parent_gasless_action(block, action, gasless_request_ids)
            action.parent_action_id = parent_acton_id
            action_ids.append(action.action_id)
            actions.append(action)
            if serialize_child_actions:
                if block.btype not in v1_ops:
                    child_actions, child_state = serialize_blocks(block.children_blocks, trace_id, trace, action.action_id,
                                                                 serialize_child_actions, gasless_request_ids)
                    for child_action in child_actions:
                        if child_action.type == 'contract_deploy':
                            continue
                        if child_action.ancestor_type is None:
                            child_action.ancestor_type = []
                        child_action.ancestor_type.append(block.btype)
                        child_action.ancestor_type = list(set(child_action.ancestor_type))
                        if child_action.action_id not in action_ids:
                            action_ids.append(child_action.action_id)
                            actions.append(child_action)
                        else:
                            raise Exception(f"Duplicate action id {child_action.action_id} in trace {trace_id}")
                    if child_state != 'ok':
                        state = child_state
    return actions, state

def create_unknown_action(trace: Trace) -> Action:
    logger.debug("Creating unknown action for " + trace.trace_id)
    tx_hashes = [n.hash for n in trace.transactions]
    failed = any(n.aborted for n in trace.transactions)
    action = Action(
        trace_id=trace.trace_id,
        type="unknown",
        action_id=trace.trace_id,
        tx_hashes=tx_hashes,
        start_lt=trace.start_lt,
        end_lt=trace.end_lt,
        start_utime=trace.start_utime,
        end_utime=trace.end_utime,
        success=not failed,
        mc_seqno_end=trace.mc_seqno_end,
        finality=trace.finality,
        value_extra_currencies=dict(),
        trace_end_lt=trace.end_lt,
        trace_end_utime=trace.end_utime,
        trace_external_hash=trace.external_hash,
        trace_mc_seqno_end=trace.mc_seqno_end
    )
    action.accounts = list(set([n.account for n in trace.transactions]))
    return action
