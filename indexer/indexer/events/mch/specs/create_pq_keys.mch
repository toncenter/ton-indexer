# Matches wallet self-sent RSVK v2 post-quantum key commitments.

opcode CreatePqKeys = 0x5253564b

matcher create_pq_keys {
    produces        create_pq_keys
    include_bounces false
    include_excess  false

    op CreatePqKeys @publication as CreatePqKeysMessage

    require body = publication.body
    let wallet = body.wallet
    reject when publication.msg.bounced or wallet != account(publication.msg.source) or wallet != account(publication.msg.destination)
    reject when body.network_global_id != publication.msg.transaction.network_global_id

    # Publication succeeds on send; the child call_contract retains receiver status.
    out {
        source:                 wallet
        destination:            wallet
        value:                  amount(publication.msg.value)
        version:                2
        network_global_id:      body.network_global_id
        ml_dsa_44_hash:         body.ml_dsa_44_hash
        slh_dsa_sha2_192s_hash: body.slh_dsa_sha2_192s_hash
    }
}
