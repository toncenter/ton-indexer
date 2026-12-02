#!/usr/bin/env python3
"""Reproducible testnet run using public v3 and webhook APIs; no direct DB writes."""
import argparse
import hashlib
import json
import os
import pathlib
import re
import subprocess
import time
import urllib.parse
import urllib.request
import urllib.error
import uuid

from common import Evidence, HTTP, eventually, normalize_address as norm, write_json
from receiver import Receiver

SUBS = '/api/webhooks/v1/subscriptions'


class Live:
    def __init__(self, root, base, receiver_url=None, receiver_port=0):
        self.root = pathlib.Path(root)
        assert self.root.stat().st_mode & 0o077 == 0, 'runtime directory must be mode 0700'
        secret_file = self.root / 'secrets.json'
        assert secret_file.stat().st_mode & 0o077 == 0, 'secrets.json must be mode 0600'
        self.config = json.loads(secret_file.read_text())
        assert urllib.parse.urlsplit(base).hostname == 'testnet.toncenter.com', 'live signing only targets testnet'
        self.api = HTTP(base, self.config['api_key'], pace=1.3)
        self.other = HTTP(base, self.config['other_api_key'], pace=1.3)
        self.v3 = HTTP(base + '/api/v3', self.config['api_key'], pace=1.3)
        self.evidence = Evidence(root, 'live')
        self.run = self.evidence.data['run_id']
        self.subscriptions = []
        self.wallets = json.loads(subprocess.check_output([str(self.root/'signer'), 'inspect', str(self.root)]))
        self.a, self.b = self.wallets['a'], self.wallets['b']
        self.receiver = Receiver(root, receiver_port)
        self.external_receiver_url = receiver_url
        self.tunnel = None
        self.operations = []

    def persist(self):
        # Secrets live only in the private runtime directory, never in reports.
        write_json(self.root/'state.private.json', {'subscriptions': self.subscriptions, 'operations': self.operations})

    def setup_tunnel(self):
        if self.external_receiver_url:
            self.url = self.external_receiver_url.rstrip('/')
            assert self.url.startswith('https://'), 'receiver must use HTTPS'
        else:
            log = self.root/('cloudflared-'+self.run+'.log')
            with log.open('ab', buffering=0) as f:
                self.tunnel = subprocess.Popen(['cloudflared', 'tunnel', '--url', self.receiver.origin],
                                               stdout=f, stderr=f, start_new_session=True)
            def ready():
                assert self.tunnel.poll() is None, 'cloudflared exited'
                matches = re.findall(r'https://[a-z0-9-]+\.trycloudflare\.com', log.read_text())
                return matches[-1] if matches else None
            self.url = eventually(ready, 'Quick Tunnel URL', 60)
        def health():
            try:
                with urllib.request.urlopen(self.url+'/healthz', timeout=10) as response:
                    return response.status == 200
            except (urllib.error.URLError, TimeoutError):
                return False
        eventually(health, 'public receiver health (including DNS propagation)', 60)
        self.evidence.data['receiver_url'] = self.url
        self.evidence.save()

    def create(self, name, kind='transactions', addresses=(), start='latest', filters=None, owner='a', key=None):
        path = '/hook/' + uuid.uuid4().hex
        body = {'url': self.url+path, 'description': 'e2e:'+self.run+':'+name, 'event_type': kind,
                'addresses': list(addresses), 'start_mc_seqno': start}
        if filters is not None:
            body['filters'] = filters
        api = self.api if owner == 'a' else self.other
        idem = key or str(uuid.uuid4())
        out = api.expect(201, 'POST', SUBS, body, key=idem)
        sub = {'id': out['subscription']['id'], 'path': path, 'name': name, 'owner': owner,
               'secret': out['secret'], 'initial': out['subscription'], 'create_body': body, 'create_key': idem}
        assert sub['initial']['status'] == 'paused' and sub['initial']['network'] == 'testnet'
        self.subscriptions.append(sub)
        self.persist()
        self.receiver.register(path, sub['id'], sub['secret'])
        return sub

    def state(self, sub):
        return (self.api if sub['owner'] == 'a' else self.other).expect(200, 'GET', SUBS+'/'+sub['id'])

    def action(self, sub, name, status=200, key=None):
        return (self.api if sub['owner'] == 'a' else self.other).expect(status, 'POST', SUBS+'/'+sub['id']+'/'+name, key=key)

    def patch(self, sub, body, status=200):
        return self.api.expect(status, 'PATCH', SUBS+'/'+sub['id'], body)

    def delete(self, sub):
        api = self.api if sub['owner'] == 'a' else self.other
        api.expect(204, 'DELETE', SUBS+'/'+sub['id'])
        self.subscriptions.remove(sub)
        self.persist()

    def batches(self, sub):
        return self.receiver.deliveries(sub['id'], 'events.batch')

    def event(self, sub, predicate, timeout=150):
        def find():
            for row in self.batches(sub):
                assert row['valid'], 'invalid signature/identity/timestamp'
                for event in row['payload']['data']['events']:
                    if predicate(event):
                        return row, event
        return eventually(find, 'matching event for '+sub['name'], timeout)

    def acked(self, sub, webhook_id):
        def acknowledged():
            logs = self.api.query(SUBS+'/'+sub['id']+'/logs', webhook_id=webhook_id)['logs']
            return next((log for log in logs if log['result']=='succeeded' and log['applied_to_state']), None)
        return eventually(acknowledged, 'durable delivery ACK', 45, 2)

    def send(self, label, wallet='a', to=None, amount='10000000', jetton_wallet=None,
             jetton_amount='1000', forward_amount='1', bounce=False):
        address = self.wallets[wallet]
        info = self.v3.query('/walletInformation', address=address)
        seqno = info.get('seqno') or 0
        query_id = int.from_bytes(os.urandom(6), 'big')
        request = {'wallet': wallet, 'seqno': seqno, 'initialized': info['status']=='active',
                   'to': to or (self.b if wallet=='a' else self.a), 'amount': amount,
                   'comment': 'e2e:'+self.run+':'+label, 'bounce': bounce, 'query_id': query_id}
        if jetton_wallet:
            request.update(jetton_wallet=jetton_wallet, jetton_amount=jetton_amount, forward_amount=forward_amount)
        signed = json.loads(subprocess.check_output([str(self.root/'signer'), 'sign', str(self.root)], input=json.dumps(request).encode()))
        op = {'label': label, 'request': request, 'signed': signed, 'submitted_at': time.time()}
        self.operations.append(op)
        self.persist()  # BOC is durable BEFORE broadcast; replay only the same BOC after a network error.
        response = self.v3.expect(200, 'POST', '/message', {'boc': signed['boc']})
        op['broadcast'] = response
        self.persist()
        def indexed():
            rows = self.v3.query('/transactionsByMessage', body_hash=signed['body_hash'], direction='in')['transactions']
            return next((r for r in rows if norm(r['account'])==address), None)
        tx = eventually(indexed, 'indexed signed operation '+label, 180, 2)
        assert not tx['description']['aborted'], 'wallet transaction aborted: '+label
        op['transaction'] = tx
        self.persist()
        print('  confirmed '+label+' mc='+str(tx['mc_block_seqno']), flush=True)
        return tx, query_id

    def gateway(self):
        with self.evidence.scenario('gateway_authorization_isolation_and_quotas'):
            anonymous = HTTP(self.api.base)
            assert anonymous.call('GET', SUBS)[0] == 401
            assert HTTP(self.api.base, 'invalid-e2e-key').call('GET', SUBS)[0] == 401
            for api in [self.api, self.other]:
                assert api.expect(200, 'GET', SUBS)['subscriptions']==[], 'use empty dedicated test accounts'
            a = self.create('owner-a')
            b = self.create('owner-b', owner='b')
            for api, foreign in [(self.api,b), (self.other,a)]:
                for method, suffix, body in [('GET','',None),('GET','/addresses',None),('GET','/logs',None),
                                              ('PATCH','',{'description':'forbidden'}),('POST','/rotate-secret',None),('POST','/test',None)]:
                    api.expect(404, method, SUBS+'/'+foreign['id']+suffix, body)
                api.expect(204, 'DELETE', SUBS+'/'+foreign['id'])
            assert self.state(a)['id']==a['id'] and self.state(b)['id']==b['id']
            spoof={'X-Owner-Id':'spoof','X-Max-Webhook-Subscriptions':'99999','X-Max-Webhook-Addresses':'99999'}
            assert {r['id'] for r in self.api.expect(200,'GET',SUBS,headers=spoof)['subscriptions']}=={a['id']}
            self.delete(a)
            addresses=['0:'+hashlib.sha256((self.run+str(i)).encode()).hexdigest() for i in range(100)]
            subs=[self.create('quota-'+str(i),addresses=addresses) for i in range(3)]
            body=dict(subs[0]['create_body'], addresses=[], description='forbidden fourth')
            out=self.api.expect(422,'POST',SUBS,body,headers=spoof);assert out['error']['code']=='limit_exceeded'
            out=self.api.expect(422,'PATCH',SUBS+'/'+subs[0]['id']+'/addresses',{'add':['0:'+'ab'*32],'remove':[]},headers=spoof)
            assert out['error']['code']=='limit_exceeded'
            self.delete(subs.pop())
            self.api.expect(422,'POST',SUBS,dict(body,addresses=addresses+['0:'+'ab'*32]))
            for sub in subs:self.delete(sub)
            self.delete(b)

    def diagnostic(self):
        with self.evidence.scenario('test_idempotency_rotation_and_failure_semantics'):
            sub=self.create('diagnostic')
            initial=self.state(sub);key=str(uuid.uuid4())
            one=self.action(sub,'test',key=key);assert one['http_status']==200
            two=self.action(sub,'test',key=key);assert one==two
            assert len(self.receiver.deliveries(sub['id']))==1
            rotated=self.action(sub,'rotate-secret');self.receiver.secret(sub['path'],rotated['secret'])
            self.receiver.mode(sub['path'],status=413)
            time.sleep(11)
            out=self.action(sub,'test');assert out['http_status']==413
            current=self.state(sub);assert current['status_reason']=='manual' and current['delivery']['cursor']==initial['delivery']['cursor']
            assert all(r['valid'] for r in self.receiver.deliveries(sub['id']))
            self.action(sub,'resume');self.action(sub,'test',status=409);self.action(sub,'pause')
            self.delete(sub)

    def ordinary(self):
        with self.evidence.scenario('live_transactions_latest_payload_retry_and_backfill') as evidence:
            sub=self.create('ordinary',addresses=[self.a,self.b])
            self.action(sub,'resume')
            self.receiver.mode(sub['path'],actions=[{'status':500}],status=200)
            tx,_=self.send('fund-secondary',amount='1000000000')
            row,event=self.event(sub,lambda e:e['id']=='tx:testnet:'+tx['hash'])
            assert event['mc_seqno']>=sub['initial']['start_mc_seqno']
            assert event['transaction']['account_state_after'] is not None
            assert event['transaction']['out_msgs']
            retry=eventually(lambda:next((r for r in self.batches(sub) if r['webhook_id']==row['webhook_id'] and r['status']==200),None),'500 retry',40)
            assert retry['body_sha256']==row['body_sha256'] and retry['timestamp']!=row['timestamp']
            self.acked(sub,retry['webhook_id'])
            evidence['retry_seconds']=retry['received_at']-row['received_at']
            txb,_=self.send('deploy-secondary-and-return',wallet='b')
            self.event(sub,lambda e:e['id']=='tx:testnet:'+txb['hash'])
            self.action(sub,'pause')
            # latest is fixed at creation even when source head changes before resume/replay.
            replay=self.api.expect(201,'POST',SUBS,sub['create_body'],key=sub['create_key'])
            assert replay['subscription']['start_mc_seqno']==sub['initial']['start_mc_seqno']
            self.delete(sub)
            backfill=self.create('backfill',addresses=[self.a,self.b],start=tx['mc_block_seqno'])
            self.action(backfill,'resume')
            self.event(backfill,lambda e:e['id']=='tx:testnet:'+tx['hash'])
            self.event(backfill,lambda e:e['id']=='tx:testnet:'+txb['hash'])
            self.action(backfill,'pause');self.delete(backfill)
            evidence['wallet_transaction_hashes']=[tx['hash'],txb['hash']]
            self.fund_tx=tx

    def jettons(self):
        with self.evidence.scenario('live_jetton_directions_master_filter_and_confirmed_credit') as evidence:
            master=norm(self.config['master'])
            outgoing=self.create('jetton-out','jetton_transfers',[self.a],filters={'direction':'outgoing','jetton_masters':[master]})
            incoming=self.create('jetton-in','jetton_transfers',[self.b],filters={'direction':'incoming','jetton_masters':[master]})
            rejected=self.create('jetton-wrong-master','jetton_transfers',[self.a,self.b],filters={'direction':'both','jetton_masters':['0:'+'00'*32]})
            for sub in [outgoing,incoming,rejected]:self.action(sub,'resume')
            tx,qid=self.send('jetton-a-to-b',jetton_wallet=self.config['jetton_wallet'],amount='80000000',jetton_amount='1000')
            predicate=lambda e:e['type']=='jetton_transfer' and e['jetton_transfer']['query_id']==str(qid)
            ro,eo=self.event(outgoing,predicate);ri,ei=self.event(incoming,predicate)
            assert eo['id']==ei['id'] and eo['jetton_transfer']['amount']==ei['jetton_transfer']['amount']=='1000'
            assert 'receipt' not in eo and 'receipt' not in ei
            assert norm(eo['jetton_transfer']['source'])==self.a and norm(eo['jetton_transfer']['destination'])==self.b
            assert [norm(a) for a in eo['matched_addresses']]==[self.a] and [norm(a) for a in ei['matched_addresses']]==[self.b]
            assert eo['receiver_transaction']['mc_block_seqno']==eo['mc_seqno']
            for transaction in [eo['sender_transaction'],eo['receiver_transaction']]:
                assert not transaction['description']['aborted'] and transaction['account_state_after'] is not None
            actual=self.v3.query('/transactions',hash=eo['receiver_transaction']['hash'])['transactions']
            assert actual and actual[0]['mc_block_seqno']==eo['mc_seqno']
            for sub,row in [(outgoing,ro),(incoming,ri)]:self.acked(sub,row['webhook_id'])
            eventually(lambda:self.state(rejected)['delivery']['position']['mc_seqno']>=eo['mc_seqno'],
                       'wrong-master filter scanned receiver block',75,2)
            assert not self.batches(rejected), 'wrong master emitted an event'
            for sub in [outgoing,incoming,rejected]:self.action(sub,'pause');self.delete(sub)
            wallets=self.v3.query('/jetton/wallets',owner_address=self.b,jetton_address=master)['jetton_wallets']
            assert len(wallets)==1
            self.b_jetton_wallet=wallets[0]['address']
            both=self.create('jetton-both','jetton_transfers',[self.a,self.b],filters={'direction':'both','jetton_masters':[master]})
            self.action(both,'resume')
            _,qid=self.send('jetton-b-to-a-no-notification',wallet='b',jetton_wallet=self.b_jetton_wallet,amount='80000000',jetton_amount='1000',forward_amount='0')
            row,event=self.event(both,lambda e:e['type']=='jetton_transfer' and e['jetton_transfer']['query_id']==str(qid))
            assert 'receipt' not in event and event['jetton_transfer']['amount']=='1000'
            assert sorted(norm(a) for a in event['matched_addresses'])==sorted([self.a,self.b])
            assert len([e for e in row['payload']['data']['events'] if e['id']==event['id']])==1
            self.acked(both,row['webhook_id']);self.action(both,'pause');self.delete(both)
            evidence['confirmed_event_id']=event['id'];evidence['notification_not_required']=True

    def failures(self):
        with self.evidence.scenario('http_retry_after_disconnect_autopause_and_immutable_pending'):
            # Replay a known block, so every case has a bounded, independently known event.
            for label,actions,default in [
                ('retry-after',[{'status':429,'headers':{'Retry-After':'7'}}],{'status':200}),
                ('lost-response',[{'disconnect':True}],{'status':200}),
                ('timeout',[{'delay':16}],{'status':200}),
                ('endpoint-gone',[],{'status':410}),
                ('payload-too-large',[],{'status':413}),
            ]:
                sub=self.create(label,addresses=[self.a],start=self.fund_tx['mc_block_seqno'])
                self.receiver.mode(sub['path'],actions=actions,**default)
                self.action(sub,'resume')
                first,_=self.event(sub,lambda e:e['id']=='tx:testnet:'+self.fund_tx['hash'])
                if label in ['endpoint-gone','payload-too-large']:
                    current=eventually(lambda:(s if (s:=self.state(sub))['status']=='paused' else None),'automatic endpoint pause',30,2)
                    assert current['status_reason']==('endpoint_gone' if label=='endpoint-gone' else 'payload_too_large')
                    pending=current['delivery']['pending'];assert pending['webhook_id']==first['webhook_id']
                    # Lowering limits cannot repack an existing pending batch.
                    self.patch(sub,{'delivery_limits':{'max_bytes':1024,'max_events':1}})
                    self.receiver.mode(sub['path'],status=200);self.action(sub,'resume')
                replay=eventually(lambda:next((r for r in self.batches(sub) if r['webhook_id']==first['webhook_id'] and r['status']==200 and r is not first),None),'successful replay '+label,45)
                assert replay['body_sha256']==first['body_sha256']
                if label=='retry-after':assert replay['received_at']-first['received_at']>=6.5
                self.acked(sub,replay['webhook_id']);self.action(sub,'pause');self.delete(sub)

    def lifecycle(self):
        with self.evidence.scenario('pause_changes_and_rotation_with_pending'):
            sub=self.create('lifecycle',addresses=[self.a],start=self.fund_tx['mc_block_seqno'])
            self.receiver.mode(sub['path'],status=500);self.action(sub,'resume')
            first,_=self.event(sub,lambda e:e['id']=='tx:testnet:'+self.fund_tx['hash'])
            self.api.expect(200,'PATCH',SUBS+'/'+sub['id']+'/addresses',{'add':[self.b],'remove':[]})  # active: pending bytes stay unchanged
            self.action(sub,'pause')
            self.api.expect(200,'PATCH',SUBS+'/'+sub['id']+'/addresses',{'add':[self.b],'remove':[]})
            self.patch(sub,{'filters':{'in_msg_opcodes':['0x00000000']}})
            rotated=self.action(sub,'rotate-secret');self.receiver.secret(sub['path'],rotated['secret'])
            self.receiver.mode(sub['path'],status=200);self.action(sub,'resume')
            replay=eventually(lambda:next((r for r in self.batches(sub) if r['webhook_id']==first['webhook_id'] and r['status']==200),None),'rotated pending',45)
            assert replay['valid'] and replay['body_sha256']==first['body_sha256']
            self.acked(sub,replay['webhook_id']);self.action(sub,'pause')
            path='/hook/'+uuid.uuid4().hex
            self.receiver.register(path,sub['id'],rotated['secret'])
            self.patch(sub,{'url':self.url+path})
            before=len(self.receiver.records)
            self.action(sub,'test')
            assert any(r['subscription_id']==sub['id'] for r in self.receiver.records[before:])
            self.delete(sub)

    def filters_and_batches(self):
        with self.evidence.scenario('opcode_address_filters_and_batch_limits'):
            # Replay the full trace of our known funding transfer. The external
            # signed wallet call and the inbound comment have different opcodes.
            trace=[self.fund_tx]+self.v3.query('/adjacentTransactions',hash=self.fund_tx['hash'],direction='out')['transactions']
            expected={t['hash'] for t in trace if norm(t['account']) in [self.a,self.b]
                      and t.get('in_msg') and t['in_msg'].get('opcode') in ['0x00000000','0x0',0]}
            assert expected, 'funding trace must contain an inbound comment'
            start=self.fund_tx['mc_block_seqno']
            positive=self.create('opcode-positive',addresses=[self.a,self.b],start=start,
                                 filters={'in_msg_opcodes':['0x00000000']})
            negative=self.create('opcode-negative',addresses=[self.a,self.b],start=start,
                                 filters={'in_msg_opcodes':['0x12345678']})
            empty=self.create('empty-addresses',start=start)
            self.patch(positive,{'delivery_limits':{'max_events':1,'max_bytes':1024}})
            for sub in [positive,negative,empty]:self.action(sub,'resume')
            end=max(t['mc_block_seqno'] for t in trace)
            for h in expected:
                row,event=self.event(positive,lambda e:e['transaction']['hash']==h)
                assert len(row['payload']['data']['events'])==1
                assert (self.receiver.root/row['body_file']).stat().st_size>1024
                assert row['payload']['data']['events'][0]['transaction']['in_msg']['message_content']['body']
                self.acked(positive,row['webhook_id'])
            for sub in [negative,empty]:
                eventually(lambda:self.state(sub)['delivery']['position']['mc_seqno']>end,
                           'negative filter scanned past expected block',75,2)
                assert not self.batches(sub)
            for sub in [positive,negative,empty]:self.action(sub,'pause');self.delete(sub)

    def rejected_jetton(self):
        with self.evidence.scenario('failed_jetton_has_no_credit_webhook') as evidence:
            wallet=self.v3.query('/jetton/wallets',address=self.config['jetton_wallet'])['jetton_wallets'][0]
            sub=self.create('failed-jetton','jetton_transfers',[self.a,self.b],
                            filters={'direction':'both','jetton_masters':[norm(self.config['master'])]})
            transaction_sub=self.create('failed-jetton-transaction',addresses=[norm(self.config['jetton_wallet'])])
            self.action(sub,'resume')
            self.action(transaction_sub,'resume')
            tx,qid=self.send('jetton-insufficient-balance',jetton_wallet=self.config['jetton_wallet'],
                             amount='80000000',jetton_amount=str(int(wallet['balance'])+1))
            def sender_failed():
                children=self.v3.query('/adjacentTransactions',hash=tx['hash'],direction='out')['transactions']
                return next((t for t in children if norm(t['account'])==norm(self.config['jetton_wallet'])),None)
            sender=eventually(sender_failed,'failed jetton-wallet indexed',120,2)
            assert sender['description']['aborted'], 'expected insufficient jetton balance rejection'
            transaction_row,transaction_event=self.event(transaction_sub,lambda e:e['transaction']['hash']==sender['hash'])
            assert transaction_event['transaction']['description']['aborted']
            self.acked(transaction_sub,transaction_row['webhook_id'])
            eventually(lambda:self.state(sub)['delivery']['position']['mc_seqno']>sender['mc_block_seqno'],
                       'jetton reader scans failed sender block',90,2)
            assert not self.batches(sub), 'failed jetton transfer produced a credit webhook'
            self.action(sub,'pause');self.delete(sub)
            self.action(transaction_sub,'pause');self.delete(transaction_sub)
            evidence.update(sender_transaction_hash=sender['hash'],query_id=str(qid),no_credit_event=True)

    def refund(self):
        with self.evidence.scenario('return_secondary_wallet_funds') as evidence:
            info=self.v3.query('/walletInformation',address=self.b)
            amount=int(info['balance'])-20_000_000
            if amount>0:
                tx,_=self.send('return-secondary-funds',wallet='b',amount=str(amount))
                evidence['transaction_hash']=tx['hash']
            evidence['reserve_nano_ton']=20_000_000

    def finish(self):
        errors=[]
        # Reconcile a create whose response was lost/interrupted before its ID
        # reached the local journal. Only this run's random description prefix
        # is eligible; existing user subscriptions are never swept.
        for owner,api in [('a',self.api),('b',self.other)]:
            try:
                rows=api.expect(200,'GET',SUBS)['subscriptions']
                known={sub['id'] for sub in self.subscriptions}
                for row in rows:
                    if row['description'].startswith('e2e:'+self.run+':') and row['id'] not in known:
                        self.subscriptions.append({'id':row['id'],'owner':owner,'name':'recovered-create'})
            except Exception as error:
                errors.append('cleanup inventory: '+str(error))
        for sub in list(self.subscriptions):
            try:self.delete(sub)
            except Exception as error:errors.append(str(error))
        self.evidence.data['cleanup_errors']=errors
        self.evidence.data['finished_at']=time.time()
        self.evidence.data['received_requests']=len(self.receiver.records)
        self.evidence.data['all_signatures_valid']=all(r['valid'] for r in self.receiver.records)
        self.evidence.save()
        if self.tunnel:
            self.tunnel.terminate()
            try:self.tunnel.wait(timeout=10)
            except subprocess.TimeoutExpired:self.tunnel.kill();self.tunnel.wait()
        self.receiver.close()
        assert not errors, 'failed to remove temporary subscriptions'

    def run_all(self):
        try:
            with self.evidence.scenario('preflight_wallets_and_public_receiver'):
                self.setup_tunnel()
                a=self.v3.query('/walletInformation',address=self.a)
                assert a['wallet_type']=='wallet v5 r1' and a['wallet_id']==2147483645
                assert int(a['balance'])>2_000_000_000, 'test wallet needs at least 2 test TON for this suite'
                self.evidence.data['wallets']={'a':self.a,'b':self.b}
            self.gateway()
            self.diagnostic()
            self.ordinary()
            self.jettons()
            self.rejected_jetton()
            self.failures()
            self.lifecycle()
            self.filters_and_batches()
            self.refund()
        finally:
            self.finish()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runtime',required=True,type=pathlib.Path)
    p.add_argument('--api-base',default='https://testnet.toncenter.com')
    p.add_argument('--receiver-url',help='Existing public HTTPS tunnel to the local receiver port')
    p.add_argument('--receiver-port',type=int,default=0)
    args=p.parse_args()
    os.umask(0o077)
    Live(args.runtime,args.api_base,args.receiver_url,args.receiver_port).run_all()
