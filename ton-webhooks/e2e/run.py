#!/usr/bin/env python3
"""Build and run webhook e2e suites, retaining machine-readable evidence."""
import argparse
import json
import os
import pathlib
import platform
import socket
import subprocess
import sys
import tempfile
import time
import uuid

from common import write_json
from audit import REQUIRED_PROCESSES, audit_live

HERE=pathlib.Path(__file__).resolve().parent
MODULE=HERE.parent
REPO=MODULE.parent


def command(args,log,env=None):
    print('RUN '+str(args[0])+' '+str(args[1]),flush=True)
    with pathlib.Path(log).open('wb') as output:
        p=subprocess.Popen([str(x) for x in args],cwd=REPO,env=env,stdout=output,stderr=subprocess.STDOUT)
        while p.poll() is None:
            time.sleep(1)
        assert p.returncode==0, 'command failed; inspect '+str(log)


def prepare(root):
    command(['go','-C',MODULE,'build','-trimpath','-o',root/'signer','./e2e/signer'],root/'signer-build.log',
            {**os.environ,'CGO_ENABLED':'0'})
    command(['go','-C',MODULE,'build','-trimpath','-o',root/'ton-webhooks','.'],root/'service-build.log',
            {**os.environ,'CGO_ENABLED':'0'})


def isolated(root,keep=False):
    env={**os.environ,'CGO_ENABLED':'0','WEBHOOKS_E2E_BIN':str(root/'ton-webhooks')}
    held=[]
    for name in ['SERVICE','SOURCE','KV','KV2','API','ADMIN','API_METRICS','WORKER','WORKER_METRICS','ENDPOINT','PROXY']:
        sock=socket.socket();sock.bind(('127.0.0.1',0));held.append(sock)
        env['WEBHOOKS_TEST_'+name+'_PORT']=str(sock.getsockname()[1])
    for sock in held:sock.close()
    project='ton-webhooks-e2e-'+uuid.uuid4().hex[:10]
    compose=['docker','compose','-p',project,'-f',str(MODULE/'integration/compose.yml'),'-f',str(HERE/'compose.yml')]
    for service,image in [('source-db','ton-webhooks-pgton'),('endpoint','ton-webhooks-test-tools:local'),('smokescreen','ton-webhooks-smokescreen:local')]:
        if subprocess.run(['docker','image','inspect',image],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode:
            command(compose+['build',service],root/('build-'+service+'.log'),env)
    arch=subprocess.check_output(['docker','image','inspect','ton-webhooks-test-tools:local','--format','{{.Architecture}}'],text=True).strip()
    env['WEBHOOKS_E2E_IMAGE']='ton-webhooks-e2e:'+project
    # The Docker build context contains only a binary and Dockerfile, never
    # the live credentials, private keys, signed BOCs or subscription secrets.
    with tempfile.TemporaryDirectory(prefix='webhooks-e2e-build-') as name:
        build=pathlib.Path(name)
        command(['go','-C',MODULE,'build','-trimpath','-o',build/'ton-webhooks','.'],root/'linux-build.log',
                {**env,'GOOS':'linux','GOARCH':arch})
        (build/'Dockerfile').write_text('FROM ton-webhooks-test-tools:local\nCOPY ton-webhooks /usr/local/bin/ton-webhooks\nENTRYPOINT ["/usr/local/bin/ton-webhooks"]\n')
        command(['docker','build','-t',env['WEBHOOKS_E2E_IMAGE'],build],root/'image-build.log',env)
    if platform.system()=='Linux':
        extra=root/'linux-host-gateway.json'
        write_json(extra,{'services':{'smokescreen':{'extra_hosts':['host.docker.internal:host-gateway']}}})
        compose+=['-f',str(extra)]
    write_json(root/'isolated-stack.json',{'project':project,'ports':{k:v for k,v in env.items() if k.startswith('WEBHOOKS_TEST_')},'compose':compose})
    started=time.time()
    try:
        command(compose+['up','-d','--no-build','--wait','api','worker','endpoint','kvrocks-second','smokescreen'],root/'compose-up.log',env)
        with (root/'go-tests.jsonl').open('wb') as output,(root/'go-tests.stderr').open('wb') as error:
            p=subprocess.Popen(['go','test','-tags','integration','./...','-count=1','-json'],cwd=MODULE,env=env,stdout=output,stderr=error)
            p.wait()
        rows=[]
        for line in (root/'go-tests.jsonl').read_text().splitlines():
            try:rows.append(json.loads(line))
            except ValueError:pass
        tests=[{k:r[k] for k in ['Package','Test','Action','Elapsed'] if k in r} for r in rows if 'Test' in r and r['Action'] in ['pass','fail','skip']]
        process_cases=[r for r in tests if r['Test'].startswith('TestProcesses')]
        report={'started_at':started,'finished_at':time.time(),'exit_code':p.returncode,'tests':tests,
                'process_cases':process_cases,'required_process_cases':sorted(REQUIRED_PROCESSES),
                'passed':p.returncode==0 and REQUIRED_PROCESSES<={r['Test'] for r in process_cases if r['Action']=='pass'} and all(r['Action']=='pass' for r in process_cases)}
        write_json(root/'isolated-report.json',report)
        assert report['passed'], 'isolated suite failed; inspect go-tests.jsonl'
    finally:
        if not keep:command(compose+['down','-v','--remove-orphans'],root/'compose-down.log',env)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runtime',required=True,type=pathlib.Path)
    p.add_argument('--mode',choices=['all','live','isolated'],default='all')
    p.add_argument('--receiver-url')
    p.add_argument('--receiver-port',type=int,default=0)
    p.add_argument('--keep-stack',action='store_true')
    a=p.parse_args();os.umask(0o077)
    a.runtime=a.runtime.resolve();a.runtime.mkdir(mode=0o700,parents=True,exist_ok=True)
    assert a.runtime.stat().st_mode & 0o077==0, 'runtime directory must be private'
    prepare(a.runtime)
    if a.mode in ['all','isolated']:isolated(a.runtime,a.keep_stack)
    if a.mode in ['all','live']:
        from live import Live
        Live(a.runtime,'https://testnet.toncenter.com',a.receiver_url,a.receiver_port).run_all()
        audit_live(a.runtime)
    print('Evidence directory: '+str(a.runtime),flush=True)


if __name__=='__main__':main()
