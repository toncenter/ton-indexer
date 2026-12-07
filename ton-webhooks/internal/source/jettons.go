package source

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync/atomic"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/parse"
	"github.com/toncenter/ton-indexer/ton-index-go/index/strict"
	contract "github.com/toncenter/ton-indexer/ton-webhooks/api"
	"github.com/toncenter/ton-indexer/ton-webhooks/internal/domain"
)

// JettonTransfersReader shares the finalized snapshot/payload machinery with
// transactions, but has a typed filter and discovers positions on the receiver.
type JettonTransfersReader struct {
	Pool             *pgxpool.Pool
	Network          domain.Network
	KVPool           *strict.StrictKVPool
	unrecognized     atomic.Uint64
	ObserveExclusion func(string)
}

// UnrecognizedTransfers counts observed exclusions, including re-reads. It is
// a diagnostic metric, not unique deliveries or billing. Discovery is counted
// once even if Materialize is used for several subscriptions.
func (r *JettonTransfersReader) UnrecognizedTransfers() uint64 { return r.unrecognized.Load() }

type JettonFilter struct {
	Accounts  []models.AccountAddress
	Direction string // incoming, outgoing, both (default)
	Masters   []models.AccountAddress
}

// JettonRoutingFilter matches a subscribed address against a fully identified transfer.
type JettonRoutingFilter struct {
	direction contract.JettonFiltersDirection
	masters   map[models.AccountAddress]bool
}

func NewJettonRoutingFilter(direction string, masters []models.AccountAddress) (JettonRoutingFilter, error) {
	f := JettonRoutingFilter{direction: contract.JettonFiltersDirection(direction)}
	if f.direction == "" {
		f.direction = contract.Both
	}
	if !f.direction.Valid() {
		return f, errors.New("invalid jetton direction")
	}
	var err error
	f.masters, err = normalizedSet(masters, "master")
	return f, err
}

func (f JettonRoutingFilter) MatchesAddress(c JettonCandidate, address models.AccountAddress) bool {
	if len(f.masters) > 0 && !f.masters[c.Master] {
		return false
	}
	return (address == c.Source && f.direction != contract.Incoming) ||
		(address == c.Destination && f.direction != contract.Outgoing)
}

type JettonEvent = contract.JettonEvent

type JettonSession interface {
	Bounds() Bounds
	Discover(context.Context, domain.Cursor) (*JettonDiscovery, error)
	Materialize(context.Context, JettonSelection) (Page, error)
	Read(context.Context, domain.Cursor, JettonFilter) (Page, error)
	Close(context.Context) error
}

type JettonReader interface {
	Open(context.Context, domain.Network, domain.EventType, Limits) (JettonSession, error)
}

type jettonSession struct {
	*transactionSession
	reader *JettonTransfersReader
}
type jettonRoute struct {
	position                                  domain.Cursor
	sender, receiver                          strict.TransactionKey
	receiverWallet                            models.AccountAddress
	source, destination, sourceWallet, master models.AccountAddress
	routingComplete                           bool
	status                                    Disposition
	reason                                    string
}
type JettonDiscovery struct {
	owner  *jettonSession
	scan   *Discovery
	routes []jettonRoute
}

// Routing fields only. Missing context remains conservative: such a route can
// affect every nonempty filter, exactly as in the single-subscription reader.
type JettonCandidate struct {
	Position                    domain.Cursor
	Source, Destination, Master models.AccountAddress
	RoutingComplete             bool
}

func (r jettonRoute) candidate() JettonCandidate {
	return JettonCandidate{r.position, r.source, r.destination, r.master, r.routingComplete}
}

func (d *JettonDiscovery) Candidates() []JettonCandidate {
	out := make([]JettonCandidate, 0, len(d.routes))
	for _, r := range d.routes {
		out = append(out, r.candidate())
	}
	return out
}

// JettonSelection keeps selected positions tied to the snapshot that discovered them.
// A shared read attaches each subscription's matched addresses after materialization.
type JettonSelection struct {
	discovery *JettonDiscovery
	indices   []int
	matched   map[int][]models.AccountAddress
}

func (d *JettonDiscovery) Select(indices []int) JettonSelection {
	return JettonSelection{discovery: d, indices: slices.Clone(indices)}
}

func (d *JettonDiscovery) Filter(filter JettonFilter) (JettonSelection, error) {
	selection := JettonSelection{discovery: d}
	if d.scan.status != Ready {
		return selection, nil
	}
	accounts, err := normalizedSet(filter.Accounts, "filter account")
	if err != nil {
		return selection, err
	}
	routing, err := NewJettonRoutingFilter(filter.Direction, filter.Masters)
	if err != nil || len(accounts) == 0 {
		return selection, err
	}
	selection.matched = make(map[int][]models.AccountAddress)
	for i, route := range d.routes {
		c := route.candidate()
		// Every nonempty subscription must resolve an unidentified route before advancing.
		if c.RoutingComplete {
			var matched []models.AccountAddress
			for _, address := range [...]models.AccountAddress{c.Source, c.Destination} {
				if accounts[address] && routing.MatchesAddress(c, address) && !slices.Contains(matched, address) {
					matched = append(matched, address)
				}
			}
			if len(matched) == 0 {
				continue
			}
			slices.Sort(matched)
			selection.matched[i] = matched
		}
		selection.indices = append(selection.indices, i)
	}
	return selection, nil
}

func (r *JettonTransfersReader) Open(ctx context.Context, network domain.Network, eventType domain.EventType, limits Limits) (JettonSession, error) {
	if (network != domain.Mainnet && network != domain.Testnet) || network != r.Network || eventType != domain.JettonTransfers {
		return nil, domain.ErrCursorScope
	}
	s, err := openSnapshot(ctx, r.Pool, network, eventType, r.KVPool, limits)
	if err != nil {
		return nil, err
	}
	return &jettonSession{transactionSession: s, reader: r}, nil
}

func (s *jettonSession) Discover(parent context.Context, after domain.Cursor) (*JettonDiscovery, error) {
	scan, err := s.transactionSession.Discover(parent, after)
	if err != nil {
		return nil, err
	}
	d := &JettonDiscovery{owner: s, scan: scan}
	if scan.status != Ready || len(scan.candidates) == 0 {
		return d, nil
	}
	ctx, cancel, err := s.callContext(parent)
	if err != nil {
		return nil, err
	}
	defer cancel()
	hashes := make([]string, 0, len(scan.candidates))
	positions := map[models.HashType]domain.Cursor{}
	for _, c := range scan.candidates {
		k := keyAt(c.Position)
		hashes = append(hashes, string(k.Hash))
		positions[k.Hash] = c.Position
	}
	// LEFT joins preserve absence at every link. LIMIT 2 detects an ambiguous
	// outgoing identity without letting duplicate source rows explode a page.
	rows, err := s.tx.Query(ctx, `select R.hash,R.lt,R.account,R.aborted,R.compute_skipped,R.compute_success,R.action_success,
 I.source,I.destination,I.bounced,I.created_lt,
 O.mc_seqno,O.tx_lt,O.tx_hash,O.source,O.destination,
 S.hash,S.account,S.aborted,S.descr,SI.tx_hash,SI.opcode,
 J.tx_hash,J.tx_aborted,coalesce(J.source::text,''),coalesce(J.destination::text,''),
 coalesce(J.jetton_wallet_address::text,''),coalesce(J.jetton_master_address::text,'')
 from transactions R
 join messages I on I.mc_seqno=R.mc_block_seqno and I.tx_lt=R.lt and I.tx_hash=R.hash and I.direction='in'
 left join lateral (select mc_seqno,tx_lt,tx_hash,source,destination from messages
   where msg_hash=I.msg_hash and direction='out' and mc_seqno<=R.mc_block_seqno limit 2) O on true
 left join transactions S on S.mc_block_seqno=O.mc_seqno and S.lt=O.tx_lt and S.hash=O.tx_hash
 left join messages SI on SI.mc_seqno=S.mc_block_seqno and SI.tx_lt=S.lt and SI.tx_hash=S.hash and SI.direction='in'
 left join jetton_transfers J on J.mc_seqno=S.mc_block_seqno and J.tx_lt=S.lt and J.tx_hash=S.hash
 where R.mc_block_seqno=$1 and R.hash=any($2::text[]::tonhash[]) order by R.lt,R.hash`, scan.candidates[0].Position.MCSeqno, hashes)
	if err != nil {
		return nil, err
	}
	missing := map[int]*int64{}
	for rows.Next() {
		var h models.HashType
		var lt int64
		var rw models.AccountAddress
		var aborted, skipped, success, action, bounced *bool
		var src, dst, osrc, odst, sa *models.AccountAddress
		var created, olt *int64
		var omc *int32
		var oh, sh, si, jh *models.HashType
		var saborted, jaborted *bool
		var op *int32
		var senderKind *string
		route := jettonRoute{status: Ready}
		err = rows.Scan(&h, &lt, &rw, &aborted, &skipped, &success, &action, &src, &dst, &bounced, &created,
			&omc, &olt, &oh, &osrc, &odst, &sh, &sa, &saborted, &senderKind, &si, &op, &jh, &jaborted,
			&route.source, &route.destination, &route.sourceWallet, &route.master)
		if err != nil {
			rows.Close()
			return nil, err
		}
		pos, ok := positions[h]
		if !ok || pos.LT != uint64(lt) {
			rows.Close()
			return nil, fmt.Errorf("%w: invalid receiver position", strict.ErrSourceNotReady)
		}
		if len(d.routes) > 0 && d.routes[len(d.routes)-1].receiver.Hash == h {
			rows.Close()
			return nil, fmt.Errorf("%w: ambiguous jetton message link", strict.ErrSourceNotReady)
		}
		route.position = pos
		route.receiver = keyAt(pos)
		route.receiverWallet = rw
		route.routingComplete = jh != nil && route.source != "" && route.destination != "" && route.master != "" && route.sourceWallet != ""
		if !route.routingComplete && src != nil {
			route.sourceWallet = *src
		}
		set := func(status Disposition, reason string) { route.status = status; route.reason = reason }
		switch {
		case (bounced != nil && *bounced) || (aborted != nil && *aborted) || (skipped != nil && *skipped) || (success != nil && !*success) || (action != nil && !*action):
			set(Excluded, "receiver_failed")
		case aborted == nil || skipped == nil || success == nil || bounced == nil:
			set(NotReady, "missing_receiver_status")
		case src == nil || dst == nil || *dst != rw:
			set(Excluded, "message_address_mismatch")
		case oh == nil:
			set(NotReady, "missing_sender_message")
			missing[len(d.routes)] = created
		case omc == nil || olt == nil:
			set(NotReady, "missing_sender_position")
		case *omc < s.bounds.MinAvailableMCSeqno:
			set(DataLoss, "sender_before_hot_boundary")
		case sh == nil || sa == nil || saborted == nil || senderKind == nil || (si == nil && *senderKind == "ord"):
			set(NotReady, "missing_sender_context")
		case *saborted || (jaborted != nil && *jaborted):
			set(Excluded, "sender_failed")
		case osrc == nil || odst == nil || *osrc != *src || *odst != rw || *sa != *src:
			set(Excluded, "message_address_mismatch")
		case si == nil:
			set(Excluded, "unsupported_sender_protocol")
		case jh == nil:
			set(Excluded, "unrecognized_transfer")
		case !route.routingComplete:
			set(NotReady, "missing_transfer_routing")
		case op == nil || uint32(*op) != 0x0f8a7ea5:
			set(Excluded, "unsupported_sender_protocol")
		case route.sourceWallet != *sa:
			set(Excluded, "sender_wallet_mismatch")
		}
		if oh != nil && omc != nil && olt != nil {
			route.sender = strict.TransactionKey{MCSeqno: *omc, LT: *olt, Hash: *oh}
		}
		d.routes = append(d.routes, route)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	if len(d.routes) != len(scan.candidates) {
		return nil, fmt.Errorf("%w: missing receiver context", strict.ErrSourceNotReady)
	}
	if len(missing) > 0 {
		// The split's LT is a MAXIMUM over the cold side, not a lower bound on
		// hot shard LTs. Using it here could falsely declare a delayed shard lost.
		// Prove loss conservatively against ALL readable blocks in this snapshot.
		var floor *int64
		var unknown bool
		// Separate scalar subqueries let the existing blocks(start_lt) indexes
		// serve both probes; do not aggregate every retained block on each miss.
		err = s.tx.QueryRow(ctx, `select
 (select start_lt from blocks where mc_block_seqno between $1 and $2 and start_lt is not null order by start_lt limit 1),
 exists(select 1 from blocks where mc_block_seqno between $1 and $2 and start_lt is null)`, s.bounds.MinAvailableMCSeqno, s.bounds.HeadMCSeqno).Scan(&floor, &unknown)
		if err != nil {
			return nil, err
		}
		for i, created := range missing {
			if !unknown && floor != nil && created != nil && *created < *floor {
				d.routes[i].status = DataLoss
				d.routes[i].reason = "sender_before_hot_lt_floor"
			}
		}
	}
	if err = s.checkReady(ctx, scan.through.MCSeqno); err != nil {
		return nil, err
	}
	// The sender transaction may already be outside hot. Current verified wallet
	// ownership still identifies exactly which filters need that missing payload.
	// Never broadcast a known receiver's missing sender to unrelated owners.
	var routingWallets []models.AccountAddress
	for _, r := range d.routes {
		if !r.routingComplete && r.status != Excluded && r.sourceWallet != "" {
			routingWallets = append(routingWallets, r.sourceWallet, r.receiverWallet)
		}
	}
	wallets, err := strict.StrictJettonOwnership(ctx, s.tx, routingWallets, s.kv)
	if err != nil {
		return nil, err
	}
	for i := range d.routes {
		r := &d.routes[i]
		if r.routingComplete || r.status == Excluded || r.sourceWallet == "" {
			continue
		}
		sw, sok := wallets[r.sourceWallet]
		rw, rok := wallets[r.receiverWallet]
		if !sok || !rok {
			r.status, r.reason = Excluded, "unrecognized_wallet"
			continue
		}
		if sw.Master != rw.Master {
			r.status, r.reason = Excluded, "wallet_ownership_mismatch"
			continue
		}
		r.source, r.destination, r.master, r.routingComplete = sw.Owner, rw.Owner, sw.Master, true
	}
	for _, r := range d.routes {
		if r.status == Excluded && s.reader.ObserveExclusion != nil {
			s.reader.ObserveExclusion(r.reason)
		}
		if r.reason == "unrecognized_transfer" {
			s.reader.unrecognized.Add(1)
		}
	}
	return d, nil
}

func (s *jettonSession) Read(ctx context.Context, after domain.Cursor, filter JettonFilter) (Page, error) {
	d, err := s.Discover(ctx, after)
	if err != nil {
		return Page{ScannedThrough: after, Status: NotReady}, err
	}
	selection, err := d.Filter(filter)
	if err != nil {
		return Page{ScannedThrough: after, Status: NotReady, Reason: d.scan.reason}, err
	}
	return s.Materialize(ctx, selection)
}

func (s *jettonSession) Materialize(parent context.Context, selection JettonSelection) (Page, error) {
	d := selection.discovery
	if d == nil || d.owner != s {
		return Page{}, errors.New("discovery belongs to a different snapshot")
	}
	page := Page{ScannedThrough: d.scan.start, Status: NotReady, Reason: d.scan.reason}
	ctx, cancel, err := s.callContext(parent)
	if err != nil {
		return page, err
	}
	defer cancel()
	if d.scan.status != Ready {
		page.Status = d.scan.status
		return page, nil
	}
	var selected []int
	var walletAddresses []models.AccountAddress
	var exclusions []Candidate
	for _, i := range selection.indices {
		if i < 0 || i >= len(d.routes) {
			return page, errors.New("invalid jetton route index")
		}
		r := d.routes[i]
		if r.status == NotReady || r.status == DataLoss {
			page.Status = r.status
			page.Reason = r.reason
			return page, nil
		}
		if r.status == Excluded {
			exclusions = append(exclusions, Candidate{Position: r.position, Disposition: Excluded, Reason: r.reason})
			continue
		}
		selected = append(selected, i)
		walletAddresses = append(walletAddresses, r.sourceWallet, r.receiverWallet)
	}
	wallets, err := strict.StrictJettonOwnership(ctx, s.tx, walletAddresses, s.kv)
	if err != nil {
		return sourceFailure(page, err)
	}
	keys := []strict.TransactionKey{}
	senderKeys := []strict.TransactionKey{}
	ready := selected[:0]
	for _, i := range selected {
		r := d.routes[i]
		sw, sok := wallets[r.sourceWallet]
		rw, rok := wallets[r.receiverWallet]
		if !sok || !rok {
			// Ownership is committed before the finalized watermark. A missing
			// wallet at a ready source is an unrecognized contract, not a delayed
			// receiver. finishPage still validates KV readiness before advancing.
			if s.reader.ObserveExclusion != nil {
				s.reader.ObserveExclusion("unrecognized_wallet")
			}
			exclusions = append(exclusions, Candidate{Position: r.position, Disposition: Excluded, Reason: "unrecognized_wallet"})
			continue
		}
		if sw.Owner != r.source || sw.Master != r.master || rw.Owner != r.destination || rw.Master != r.master {
			if s.reader.ObserveExclusion != nil {
				s.reader.ObserveExclusion("wallet_ownership_mismatch")
			}
			exclusions = append(exclusions, Candidate{Position: r.position, Disposition: Excluded, Reason: "wallet_ownership_mismatch"})
			continue
		}
		ready = append(ready, i)
		keys = append(keys, r.sender, r.receiver)
		senderKeys = append(senderKeys, r.sender)
	}
	txs, err := s.loadTransactions(ctx, keys)
	if err != nil {
		return sourceFailure(page, err)
	}
	transfers, err := strict.StrictJettonTransfers(ctx, s.tx, uniqueKeys(senderKeys))
	if err != nil {
		return sourceFailure(page, err)
	}
	candidates := append([]Candidate(nil), exclusions...)
	for _, i := range ready {
		r := d.routes[i]
		sender, receiver, transfer := txs[r.sender.Hash], txs[r.receiver.Hash], transfers[r.sender.Hash]
		if sender == nil || receiver == nil || transfer == nil || receiver.InMsg == nil || receiver.InMsg.MessageContent == nil || receiver.InMsg.MessageContent.Body == nil {
			page.Reason = "missing_transfer_payload"
			return page, nil
		}
		amount, e := parse.JettonInternalAmount(string(*receiver.InMsg.MessageContent.Body))
		if e != nil {
			amount = transfer.Amount
		}
		// Keep the loaded v3 row unchanged: another receiver may reference the
		// same sender, and a parse failure must fall back to the original amount.
		confirmed := *transfer
		confirmed.Amount = amount
		event := &JettonEvent{ID: "jetton_transfer:" + string(s.network) + ":" + string(r.receiver.Hash), Type: "jetton_transfer", MCSeqno: r.receiver.MCSeqno,
			MatchedAddresses: selection.matched[i], JettonTransfer: &confirmed, SenderTransaction: sender, ReceiverTransaction: receiver}
		candidates = append(candidates, Candidate{Position: r.position, Disposition: Ready, Transaction: sender, ReceiverTransaction: receiver, JettonTransfer: &confirmed, JettonEvent: event})
	}
	sort.Slice(candidates, func(i, j int) bool {
		cmp, _ := domain.Compare(candidates[i].Position, candidates[j].Position)
		return cmp < 0
	})
	return s.finishPage(ctx, d.scan, candidates)
}
