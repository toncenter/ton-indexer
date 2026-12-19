package rowdata

const FinalizedMC = `(SELECT finalized_mc_seqno FROM _ton_indexer_progress WHERE id = 1)`

const MessageFields = `M.trace_id, M.source, M.destination, M.value,
	M.value_extra_currencies, M.fwd_fee, M.ihr_fee, M.extra_flags, M.created_lt, M.created_at, M.opcode, M.ihr_disabled, M.bounce,
	M.bounced, M.import_fee, M.body_hash, M.init_state_hash, M.msg_hash_norm`

const MessageColumns = `M.tx_hash, M.tx_lt, M.msg_hash, M.direction, ` + MessageFields
const ContentColumns = `B.hash, B.body, I.hash, I.body`

// Content joins use the MC height of the message, including grouped messages.
func BodyJoin(hot bool) string {
	if hot {
		return ` LEFT JOIN message_contents_hot B ON B.mc_seqno = M.mc_seqno AND B.hash = M.body_hash`
	}
	return ` LEFT JOIN message_contents B ON B.hash = M.body_hash`
}

func ContentJoins(hot bool) string {
	if hot {
		return BodyJoin(true) + ` LEFT JOIN message_contents_hot I ON I.mc_seqno = M.mc_seqno AND I.hash = M.init_state_hash`
	}
	return BodyJoin(false) + ` LEFT JOIN message_contents I ON I.hash = M.init_state_hash`
}

func TransactionMessages(hot bool) string {
	return `SELECT ` + MessageColumns + `, NULL, NULL, ` + ContentColumns + ` FROM messages M` + ContentJoins(hot)
}
