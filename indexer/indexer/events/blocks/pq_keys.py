from pytoniq_core.boc.exotic import CellTypes

from indexer.core.settings import Settings
from indexer.events.blocks.basic_blocks import CallContractBlock
from indexer.events.blocks.basic_matchers import BlockMatcher
from indexer.events.blocks.core import Block


class CreatePqKeysMatcher(BlockMatcher):
    opcode = 0x5253564B  # RSVK

    def __init__(self):
        super().__init__(include_excess=False, include_bounces=False)
        self.network_global_id = -3 if Settings().is_testnet else -239

    def test_self(self, block: Block) -> bool:
        return isinstance(block, CallContractBlock) and block.opcode == self.opcode and not block.is_ghost_block

    async def build_block(self, block: CallContractBlock, other_blocks: list[Block]) -> list[Block]:
        msg = block.get_message()
        if msg.bounced or msg.source is None or msg.source != msg.destination:
            return []
        body = block.get_body()
        # v1 encodes a standard wallet address without anycast, inline in one ordinary cell.
        if body.type_ != CellTypes.ordinary or body.remaining_refs or body.remaining_bits != 867:
            return []
        if body.load_uint(32) != self.opcode or body.load_uint(8) != 1:
            return []
        network = body.load_int(32)
        if network != self.network_global_id or body.preload_uint(3) != 0b100:
            return []
        if body.load_address().to_str(False).upper() != msg.source.upper() or body.load_uint(8) != 1:
            return []
        ml_hash = body.load_bytes(32).hex()
        if body.load_uint(8) != 2:
            return []
        # Sending the self-message publishes the hashes even if the receiver has no gas.
        result = Block('create_pq_keys', [], {
            **block.data,
            'extra': {
                'version': 1,
                'network_global_id': network,
                'ml_dsa_44_hash': ml_hash,
                'slh_dsa_sha2_192s_hash': body.load_bytes(32).hex(),
            },
        })
        result.merge_blocks([block])
        return [result]
