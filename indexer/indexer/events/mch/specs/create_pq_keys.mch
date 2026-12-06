opcode CreatePqKeys = 0x5253564b

matcher create_pq_keys {
    produces create_pq_keys
    entry @publication
    include_bounces false
    include_excess false

    op CreatePqKeys @publication
    parse publication as CreatePqKeysMessage
    reject when publication.body == null
    let wallet = publication.body.wallet
    reject when publication.msg.bounced or wallet != account(publication.msg.source) or wallet != account(publication.msg.destination)
    reject when publication.body.network_global_id != publication.msg.transaction.network_global_id
    # Publication succeeds on send. The child call_contract retains the receiver's status.
    out {
        source: wallet
        destination: wallet
        value: amount(publication.msg.value)
        version: 2
        network_global_id: publication.body.network_global_id
        ml_dsa_44_hash: publication.body.ml_dsa_44_hash
        slh_dsa_sha2_192s_hash: publication.body.slh_dsa_sha2_192s_hash
    }
}
