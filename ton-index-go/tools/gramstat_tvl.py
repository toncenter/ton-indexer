#!/usr/bin/python3
"""Value the known sides of recognized AMM reserves at a closed UTC day end.

Read-only on the price database. No actions, external price feed or CellDB.
"""
import collections
import datetime as dt
from fractions import Fraction
import json
import sys
import time
from typing import NamedTuple

USDT = '0:B113A994B5024A16719F69139328EB759596C38A25F59028B146FECDC3621DFE'
GRAM = frozenset(('', '0:8CDC1D7640AD5EE326527FC1AD0514F468B30DC84B0173F0E155F451B4E11F7C',
                  '0:671963027F7F85659AB55B821671688601CDCF1EE674FC7FBBB1A776A18D34A3'))
VENUES = ('stonfi', 'dedust')

# TON addresses from DefiLlama-Adapters/projects/helper/coreAssets.json,
# f36c8ba1a1eb4c67c6acfc0679a73dec35f7418c. Native and the two STON.fi
# proxy masters use our canonical GRAM valuation. Membership is not a price.
CORE = GRAM | frozenset((
    '0:D0A1CE4CDC187C79615EA618BD6C29617AF7A56D966F5A192A768F345EE63FD2',  # WTON
    '-1:' + '3'*64, '0:' + '0'*64,
    '0:9A8DA514D575D20234C3FB1395EE9138F5F1AD838ABC905DC42C2389B46BD015',  # WTON
    '0:BAD48411974FE56BDE6DDBBC612298F166DDF6BE5D504151765204CDBAF0F5F1',  # oUSDC
    '0:BFD58A0CF11062C4DF79973EE875C17756B91CFCDF0D7BB8108BB01BB657ADFC',  # oUSDT
    '0:16E361EEB720DE9BDF017B57F6ECFA17A1B82187CD6E99343E70681A2959912D',  # ETH
    '0:C2204A341D4518B0057E95332F88E77E1A44977D53EC3593068D168D380FFAFB',  # ORC
    '0:9FECD6F7E35771384DCDD238A69E047118457C4F7CE8F9E53611956CFE772136',  # WEMIX
    '0:729C13B6DF2C07CBF0A06AB63D34AF454F3D320EC1BCD8FB5C6D24D0806A17C2',  # jUSDT
    USDT, '0:2F956143C461769579BAEF2E32CC2D7BC18283F40D20BB03E432CD603AC33FFC',  # NOT
    '0:7E30FC2B7751BA58A3642F3FD59D5E96A810DDD78D8A310BFE8353BEF10500DF',  # jUSDC
    '0:CD872FA7C5816052ACDF5332260443FAEC9AACC8C21CCA4D92E7F47034D11892',  # stTON
    '0:BDF3FA8098D129B54B4F73B5BAC5D1E1FD91EB054169C3916DFC8CCD536D1000',  # tsTON
    '0:8D636010DD90D8C0902AC7F9F397D8BD5E177F131EE2CCA24CE894F15D19CEEA',  # TON_STORM
    '0:AEA78C710AE94270DC263A870CF47B4360F53CC5ED38E3DB502E9E9AFB904B11',  # USDT_STORM
    '0:FE72F474373E97032441BDB873F9A6D3AD10BAB08E6DBC7BEFA5E42B695F5400',  # CATI
    '0:AFC49CB8786F21C87045B19EDE78FC6B46C51048513F8E9A6D44060199C1BF0C',  # DOGS
    '0:086FA2A675F74347B08DD4606A549B8FDB98829CB282BC1949D3B12FBAED9DCC',  # USDe
    '0:D0E545323C7ACB7102653C073377F7E3C67F122EB94D430A250739F109D4A57D',  # tsUSDe
))

FIRST = dt.date(2022, 11, 18)

# Read these attributes at the *same version* as the two closing reserves.
# A witness is an ordinary two-reserve constant product pool, so its marginal
# rate before fees is the exact ratio of reserves. Never use a weighted pool
# to corroborate its own price.
WEIGHTED = """pool_type IN ('weighted_const_product','weighted_stableswap')
              AND ifNull(w0,0)>0 AND w0<1000000000000000000 AND w0!=500000000000000000"""
WITNESS_TIME = """if(pool_type IN ('constant_product','volatile') AND math_version>0
                 AND NOT is_locked AND isFinite(spot) AND spot>0 AND fee_denominator>0
                 AND (toUInt64(lp_fee)+protocol_fee)*100<=fee_denominator,
                 toUnixTimestamp(block_utime),0)"""


class Pool(NamedTuple):
    dex: str
    assets: tuple
    reserves: tuple
    weighted: bool = False
    witness_time: int = 0


def support_at(states, quotes, multi, end):
    """Largest corroborating external pool's smaller reserve, in nanograms."""
    wanted={a for s in states.values() if s.weighted and all(s.reserves)
            and sum(a in CORE for a in s.assets)==1 for a in s.assets if a not in CORE and a in multi}
    support={}
    if not wanted:
        return support
    for s in states.values():
        if s.weighted or s.dex not in VENUES or not end-900 <= s.witness_time < end or not all(s.reserves):
            continue
        for i,a in enumerate(s.assets):
            if a not in wanted:
                continue
            other=s.assets[1-i]
            if other not in GRAM and (other!=USDT or USDT not in quotes):
                continue
            cash=s.reserves[1-i] * (1 if other in GRAM else quotes[USDT])
            token=s.reserves[i]*quotes[a]
            # Independent closing spot must agree within 1% of the published
            # price, inclusive. Compare raw reserve values without rounding.
            if abs(cash-token)*100 <= token:
                support[a]=max(support.get(a,0),min(cash,token))
    return support


def value_pools(states, quotes, audit=False, support=None):
    result = {v: collections.Counter() for v in VENUES}
    top = {v: [] for v in VENUES}
    for pool, state in states.items():
        dex, assets, reserves = state.dex, state.assets, state.reserves
        if dex not in result:
            continue
        native = missing = 0
        values = {}
        for a, n in zip(assets, reserves):
            if not n:
                continue
            if a in GRAM:
                native += n
                values[a] = n
            elif a not in quotes:
                missing += 1
            else:
                p = quotes[a]
                # One rounding per side, to the nearest nanogram (ties upwards).
                values[a] = (2*n*p.numerator + p.denominator) // (2*p.denominator)
        core = [a for a in assets if a in CORE]
        if all(reserves) and len(core) == 1 and core[0] in values:
            # Estimate the entire pool, not an add-on to the two reserves.
            other=assets[1-assets.index(core[0])]
            core_value=reserves[assets.index(core[0])]*quotes.get(core[0],1)
            if state.weighted and other in values and support and support.get(other,0)>=core_value:
                label, known = 'full', sum(values.values())
                result[dex]['weighted_full'] += 1
            else:
                label, known = 'estimated', 2 * values[core[0]]
        else:
            label = 'none' if not values else 'partial' if missing else 'full'
            known = sum(values.values())
        c = result[dex]
        c[label] += 1
        c[label+'_nano'] += known
        c['native_nano'] += native
        if audit and known:
            top[dex].append((known, pool, label, assets, reserves))
    return result, {v: sorted(items, reverse=True)[:5] for v, items in top.items()}


def checked_close(c, day):
    end = int(dt.datetime.combine(day + dt.timedelta(days=1), dt.time(), dt.timezone.utc).timestamp())
    final = c.execute("SELECT toUnixTimestamp(done_minute) FROM aggregate_state FINAL WHERE job='price_1m'")
    live = c.execute("SELECT toUnixTimestamp(block_utime),mc_seqno FROM ingest_head FINAL WHERE writer='live'")
    if len(final) != 1 or len(live) != 1 or final[0][0] < end-60 or live[0][0] < end:
        raise ValueError("incomplete source day")
    return end


def rates(c, end):
    bounds = dict(lo=end-900, end=end, last=end-60)
    q = """SELECT asset,argMax(tuple(toString(price_raw),stale,pools,toUnixTimestamp(newest_utime)),
            tuple(minute,computed_at)) FROM price_1m
            WHERE minute>=toDateTime(%(lo)s,'UTC') AND minute<toDateTime(%(end)s,'UTC') AND {pred} GROUP BY asset"""
    out, multi = {}, set()
    def read(pred):
        return c.execute(q.format(pred=pred),bounds)
    for a, (p, stale, pools, newest) in bounded(read,'asset'):
        if a not in GRAM and a != USDT and not stale and pools and end-900 <= newest < end and p:
            if p.lower() not in ('nan','inf','-inf') and Fraction(p)>0:
                out[a] = Fraction(p)
                if pools>=2:
                    multi.add(a)
    a = c.execute("""SELECT toString(price_raw) FROM anchor_1m FINAL
        WHERE minute=toDateTime(%(last)s,'UTC') AND NOT stale AND pools>0
        AND isFinite(price_raw) AND price_raw>0""", bounds)
    if len(a)>1:
        raise ValueError("duplicate anchor")
    if a:
        out[USDT] = 1/Fraction(a[0][0])  # raw USDT per nanogram
    return out,multi


def states_at(c, day):
    # Daily rows contain changes, not inventories. Latest version before the
    # cutoff includes removals. Do not filter zero/removed reserves before argMax.
    ends = collections.defaultdict(list)
    q = """SELECT pool,argMax(tuple(day,version,removed,reserve0,reserve1),version)
           FROM pool_daily WHERE day<=toDate(%(day)s) AND {pred} GROUP BY pool"""
    head = 0
    for pred in ("pool<'0:8'", "pool>='0:8'"):
        for p,(changed,v,removed,r0,r1) in c.execute(q.format(pred=pred),{'day':str(day)}):
            head = max(head,v>>16)
            if not removed and (r0 or r1):
                ends[changed.year*100+changed.month].append((p,v,r0,r1))
    result = {}
    # Resolve pair and venue at the very SAME version, not from today's metadata.
    # Reconcile raw reserves against the independently maintained daily view.
    for month, rows in sorted(ends.items()):
        rows.sort()
        for i in range(0,len(rows),4096):
            chunk = rows[i:i+4096]
            want = {p:(v,r0,r1) for p,v,r0,r1 in chunk}
            tables=[{'name':'wanted','structure':[('pool','String'),('mc','UInt32'),('mv','UInt16')],
                     'data':[(p,v>>16,v&65535) for p,v,_,_ in chunk]}]
            q = f"""SELECT DISTINCT pool,mc_seqno,math_version,dex,asset0,asset1,reserve0,reserve1,removed,
                   {WEIGHTED},{WITNESS_TIME} FROM pool_snapshots
                   WHERE toYYYYMM(block_utime)=%(month)s AND pool BETWEEN %(lo)s AND %(hi)s
                   AND (pool,mc_seqno,math_version) IN (SELECT pool,mc,mv FROM wanted)"""
            for p,mc,mv,venue,a,b,x,y,removed,weighted,wt in c.execute(q,dict(month=month,lo=chunk[0][0],hi=chunk[-1][0]),external_tables=tables):
                if p in result or want.get(p) != ((mc<<16)|mv,x,y) or removed or a==b:
                    raise ValueError("conflicting pool snapshot: "+p)
                result[p]=Pool(venue,(a,b),(x,y),bool(weighted),wt)
            if not all(p in result for p in want):
                raise ValueError("missing pool metadata")
    return result,head


def bounded(read, column):
    """A single time range may touch too many primary-key marks in old parts.
    Retry only a read-limit exception using disjoint address ranges."""
    try:
        rows = read("1")
    except Exception as e:
        if getattr(e, 'code', None) != 158:
            raise
        cuts = [None]+['0:'+s for s in '123456789ABCDEF']+[None]
        for a,b in zip(cuts,cuts[1:]):
            pred = [f"{column}>='{a}'"] if a else []
            if b:
                pred.append(f"{column}<'{b}'")
            yield from read(' AND '.join(pred))
    else:
        yield from rows


def advance(c, day, states, head):
    # Resolve only changed pools. Require agreement between raw snapshots
    # and the daily materialized view before replacing any previous state.
    params = {'day': str(day), 'hi': str(day+dt.timedelta(days=1)), 'month': day.year*100+day.month}
    raw = f"""SELECT pool,argMax(tuple(dex,asset0,asset1,removed,reserve0,reserve1,
               bitOr(bitShiftLeft(toUInt64(mc_seqno),16),toUInt64(math_version)),{WEIGHTED},{WITNESS_TIME}),tuple(mc_seqno,math_version))
             FROM pool_snapshots WHERE toYYYYMM(block_utime)=%(month)s
              AND block_utime>=toDateTime(%(day)s,'UTC') AND block_utime<toDateTime(%(hi)s,'UTC')
               AND {{pred}} GROUP BY pool"""
    daily = dict(c.execute("""SELECT pool,argMax(tuple(version,removed,reserve0,reserve1),version)
            FROM pool_daily WHERE day=toDate(%(day)s) GROUP BY pool""",params))
    for p,(dex,a,b,removed,x,y,v,weighted,wt) in bounded(lambda pred:c.execute(raw.format(pred=pred),params),'pool'):
        if (v,removed,x,y) != daily.pop(p,None):
            raise ValueError("daily and raw reserves disagree: "+p)
        head=max(head,v>>16)
        if removed or not (x or y):
            states.pop(p,None)
        elif a==b:
            raise ValueError("invalid funded pool: "+p)
        else:
            states[p]=Pool(dex,(a,b),(x,y),bool(weighted),wt)
    if daily:
        raise ValueError("missing raw pool updates")
    return head


def projection(day, head, counts):
    b={'method':3}
    total=priced=count=partial=0
    for v in VENUES:
        c=counts[v]
        b[v+':weighted_full']=c['weighted_full']
        for key in ('full','estimated','partial','none'):
            b[v+':'+key]=c[key]
        for key in ('full','estimated','partial','native'):
            whole,rem=divmod(c[key+'_nano'],10**9)
            if whole>=2**64:
                raise OverflowError('priced reserves exceed storage format')
            b[v+':'+key+'_gram']=whole
            b[v+':'+key+'_nano']=rem
        total+=c['full_nano']+c['estimated_nano']+c['partial_nano']
        priced+=c['full']+c['estimated']+c['partial']
        count+=c['full']+c['estimated']+c['partial']+c['none']
        partial+=c['partial']+c['none']
    if not head:
        raise ValueError("no dated source state")
    end=day+dt.timedelta(days=1)
    return dict(metric='dex_tvl_gram_v2',day=str(day),value=count,
                amount_nanoton=str(total) if priced or not count else None,
                is_partial=int(bool(partial)),source_mc_seqno=head,data_through=str(end)+' 00:00:00',breakdown=b)


def run(c, lo, hi, emit, audit=False):
    if not FIRST<=lo<hi<=dt.datetime.now(dt.timezone.utc).date() or (hi-lo).days>31:
        raise ValueError('expected 1..31 closed days in the source history')
    checked_close(c,hi-dt.timedelta(days=1))
    started=time.monotonic()
    states,head=states_at(c,lo)
    for i in range((hi-lo).days):
        day=lo+dt.timedelta(days=i)
        end=int(dt.datetime.combine(day+dt.timedelta(days=1),dt.time(),dt.timezone.utc).timestamp())
        if i:
            head=advance(c,day,states,head)
        quotes,multi=rates(c,end)
        counts,top=value_pools(states,quotes,audit,support_at(states,quotes,multi,end))
        row=projection(day,head,counts)
        if audit:
            print(json.dumps(dict(day=str(day),byDex=counts,top=top,seconds=round(time.monotonic()-started,3))),file=sys.stderr)
        emit(row)


def client():
    from clickhouse_driver import Client
    with open('/etc/gramstat-dex-snapshots.json',encoding='utf-8') as f:
        config=json.load(f)
    return Client(**config,database='dex_snapshots',connect_timeout=5,send_receive_timeout=40,
                  settings={'readonly':1,'max_execution_time':25,'max_threads':2,
                            'max_memory_usage':300000000,'max_rows_to_read':5000000,'max_result_rows':100000})


if __name__ == '__main__':
    # Forced SSH command: fixed database and fixed queries only.
    try:
        req=json.loads(sys.stdin.buffer.read(512))
        run(client(),dt.date.fromisoformat(req['from']),dt.date.fromisoformat(req['to']),
            lambda row:print(json.dumps(row),flush=True))
    except Exception as exc:
        print('TVL source read failed:',type(exc).__name__,getattr(exc,'code',''),file=sys.stderr)
        sys.exit(1)
