#!/usr/bin/env python3
"""Audit persisted live evidence and current public API state after a run."""
import argparse
import copy
import hashlib
import json
import pathlib

from common import HTTP, normalize_address as norm, write_json

REQUIRED_LIVE={
 'preflight_wallets_and_public_receiver','gateway_authorization_isolation_and_quotas',
 'test_idempotency_rotation_and_failure_semantics','live_transactions_latest_payload_retry_and_backfill',
 'live_jetton_directions_master_filter_and_confirmed_credit','failed_jetton_has_no_credit_webhook',
 'http_retry_after_disconnect_autopause_and_immutable_pending','pause_changes_and_rotation_with_pending',
 'opcode_address_filters_and_batch_limits','return_secondary_wallet_funds',
}
REQUIRED_PROCESSES={
 'TestProcessesCrashRetryAndGracefulShutdown','TestProcessesDelayedJettonReceiver',
 'TestProcessesSourceOutageAndOutboxReplay','TestProcessesFailureThresholdRetentionAndSuspend',
 'TestProcessesURLABARejectsLateWorker','TestProcessesCrashAfterEndpointAcceptanceBeforeACK',
 'TestProcessesKVPartitionAndMissingPayload','TestProcessesConcurrentOwnerQuota','TestProcessesAPIRestartIdempotency',
}


def audit_live(root):
 root=pathlib.Path(root)
 report=json.loads((root/'live-report.json').read_text());config=json.loads((root/'secrets.json').read_text())
 passed={s['name'] for s in report['scenarios'] if s['status']=='passed'}
 assert REQUIRED_LIVE<=passed,'live scenarios missing: '+str(REQUIRED_LIVE-passed)
 assert not report['cleanup_errors'] and report['all_signatures_valid']
 received=[]
 for path in (root/'received').glob('*.json'):
  row=json.loads(path.read_text())
  if not report['started_at']<=row['received_at']<=report['finished_at']:continue
  body=(root/'received'/row['body_file']).read_bytes()
  assert row['valid'] and hashlib.sha256(body).hexdigest()==row['body_sha256']
  row['payload']=json.loads(body);row['bytes']=len(body);received.append(row)
 assert received
 ids={}
 for r in received:ids.setdefault(r['webhook_id'],set()).add(r['body_sha256'])
 assert all(len(values)==1 for values in ids.values()),'retry changed stored body'
 phase=next(s for s in report['scenarios'] if s['name']=='opcode_address_filters_and_batch_limits')
 oversized=[r for r in received if phase['started_at']<=r['received_at']<=phase['finished_at']]
 assert oversized and all(r['bytes']>1024 and len(r['payload']['data']['events'])==1 for r in oversized)
 events={e['id']:e for r in received for e in r['payload'].get('data',{}).get('events',[])}
 wallets=json.loads((root/'wallets.json').read_text())
 transaction_accounts={wallets['a'],wallets['b'],norm(config['jetton_wallet'])}
 for event in events.values():
  assert event['matched_addresses']
  if event['type']=='transaction':
   assert norm(event['transaction']['account']) in transaction_accounts
   assert all(norm(a) in transaction_accounts for a in event['matched_addresses'])
  else:
   assert 'receipt' not in event and event['jetton_transfer']['amount']=='1000'
   assert all(norm(a) in [wallets['a'],wallets['b']] for a in event['matched_addresses'])
   assert norm(event['jetton_transfer']['jetton_master'])==norm(config['master'])
 for api_key in [config['api_key'],config['other_api_key']]:
  api=HTTP('https://testnet.toncenter.com',api_key,pace=1.3)
  assert api.expect(200,'GET','/api/webhooks/v1/subscriptions')['subscriptions']==[]
 v3=HTTP('https://testnet.toncenter.com/api/v3',config['api_key'],pace=1.3)
 # Independent oracle: the public v3 implementation, not the webhook loader.
 # The contract deliberately omits ton-marker decoded enrichment only.
 transactions={}
 for event in events.values():
  for field in ['transaction','sender_transaction','receiver_transaction']:
   if field in event:transactions[event[field]['hash']]=event[field]
 def canonical(transaction):
  out=copy.deepcopy(transaction)
  for message in [out.get('in_msg')]+out.get('out_msgs',[]):
   if message is None:continue
   message['decoded_opcode']=None
   if message.get('message_content') is not None:message['message_content']['decoded']=None
  return out
 for tx_hash,got in transactions.items():
  rows=v3.query('/transactions',hash=tx_hash)['transactions']
  assert len(rows)==1
  assert canonical(rows[0])==canonical(got), 'full transaction payload differs from public v3: '+tx_hash
 refund=next(s for s in report['scenarios'] if s['name']=='return_secondary_wallet_funds')
 sender=v3.query('/transactions',hash=refund['transaction_hash'])['transactions'][0]
 def receipt():
  return next((t for t in v3.query('/adjacentTransactions',hash=sender['hash'],direction='out')['transactions']
               if norm(t['account'])==norm(config['address'])),None)
 from common import eventually
 recipient=eventually(receipt,'refund credited to original wallet',60,2)
 assert not recipient['description']['aborted'] and int(recipient['in_msg']['value'])>0
 info=v3.query('/walletInformation',address=wallets['b'])
 assert int(info['balance'])<=20_000_000,'secondary wallet still holds unreturned test TON'
 out={'passed':True,'required_live_scenarios':len(REQUIRED_LIVE),'requests':len(received),
      'unique_transactions':sum(e['type']=='transaction' for e in events.values()),
      'unique_jetton_transfers':sum(e['type']=='jetton_transfer' for e in events.values()),
      'full_transactions_matched_public_v3':len(transactions),
      'oversized_complete_events':len(oversized),'account_cleanup_verified':True,
      'refund_recipient_transaction_hash':recipient['hash'],'secondary_balance_nano_ton':info['balance']}
 write_json(root/'live-audit.json',out)
 return out


if __name__=='__main__':
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--runtime',required=True,type=pathlib.Path)
 print(json.dumps(audit_live(p.parse_args().runtime),indent=2))
