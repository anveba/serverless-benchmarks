"""Owned-group lease watchdog. No deployment credentials are used on the driver."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import time
from urllib.request import Request, urlopen, build_opener, ProxyHandler
from urllib.error import HTTPError
from urllib.parse import urlencode


def timestamp(value):
    if not isinstance(value,str):
        raise ValueError('Deadline must be a timestamp')
    value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise ValueError('Deadline must include a timezone')
    return value


def scope(config):
    if not re.fullmatch('[0-9a-f]{32}', config['owner']):
        raise ValueError('Invalid owner')
    if not re.fullmatch('[0-9a-fA-F-]{36}', config['subscription']):
        raise ValueError('Invalid subscription')
    if config['resource_group'] != 'sebs-parallel-' + config['owner'][:12]:
        raise ValueError('Unexpected resource group')
    return '/subscriptions/' + config['subscription'] + '/resourceGroups/' + config['resource_group']


def prepare(plan, now=None):
    now = now or datetime.now(timezone.utc)
    scope(plan)
    recovery=plan.get('billing_recovery')
    hard = min(now + timedelta(minutes=90) if recovery else now + timedelta(hours=3), timestamp(plan['stop_before_utc']))
    if hard <= now + timedelta(minutes=10):
        raise ValueError('Study is too close to the credit stop date')
    rates = plan['prices']['USD']['vm_hourly']
    meters = plan['prices']['USD']['records']
    compute = meters['function_compute']['retailPrice']
    requests = meters['function_requests']['retailPrice'] / 10
    if min(compute, requests, *rates.values()) <= 0:
        raise ValueError('Missing positive price evidence')
    hours = (hard-now).total_seconds()/3600
    if recovery:
        if recovery.get('native_task_limit')!=597 or recovery.get('function_timeout_s')!=300 or recovery.get('observations_per_cell')!=3 or len(recovery.get('cells',[]))!=8:
            raise ValueError('Recovery budget differs from the frozen eight-cell plan')
        vm=hours*rates['Standard_D2s_v5']
        functions=597*(4*300*compute+requests)
        upper=vm+functions+3
        if upper>=min(25,recovery['phase_ceiling_usd']):raise ValueError('Billing recovery exceeds its phase ceiling')
        return {k:plan[k] for k in ('owner','subscription','resource_group')} | {
            'created_at':now.isoformat(),'hard_stop_utc':hard.isoformat(),
            'lease_until_utc':min(hard,now+timedelta(minutes=60)).isoformat(),
            'reservation_usd':{'vms':vm,'functions':functions,'contingency':3,'total':upper},
            'planned_function_tasks':597,'request_reservation':597,'watchdog_deployed':False,
            'scope':'Billing-only recovery phase reservation; one driver and no query-worker VMs. Prior campaign costs remain separate; not an invoice or billing limit'}
    workers=plan.get('distributed_vm_max_workers',32)
    if type(workers) is not int or workers not in (16,32):raise ValueError('Invalid approved VM count')
    vm = hours * ((workers+1)*rates['Standard_D2s_v5'] + rates['Standard_D16s_v5'] + rates['Standard_D32s_v5'])
    functions = hours*3600*32*4*compute + 5000*requests
    prior=float(plan.get('prior_spend_reservation_usd',0))
    if prior<0:raise ValueError('Prior spending reservation must not be negative')
    upper = vm + functions + 15 + prior
    if upper >= min(80, plan['spend_ceiling_usd']):
        raise ValueError('Hard-stop reservation leaves insufficient spending headroom')
    return {k: plan[k] for k in ('owner', 'subscription', 'resource_group')} | {
        'created_at': now.isoformat(), 'hard_stop_utc': hard.isoformat(),
        'lease_until_utc': min(hard, now+timedelta(minutes=60)).isoformat(),
        'reservation_usd': {'vms': vm, 'functions': functions, 'contingency': 15, 'prior_phase_reservation':prior, 'total': upper},
        'planned_function_tasks': 2142, 'request_reservation': 5000,
        'watchdog_deployed': False,
        'scope': 'Combined conservative list-price reservation including prior-phase allowance; not an Azure billing limit; deletion completion can lag the request'}


def renew(config, minutes=60, now=None):
    now = now or datetime.now(timezone.utc)
    scope(config)
    hard = timestamp(config['hard_stop_utc'])
    if now >= hard or not 1 <= minutes <= 90:
        raise ValueError('Lease extension is outside the allowed lifetime')
    return dict(config, lease_until_utc=min(hard, now+timedelta(minutes=minutes)).isoformat())


def due(config, lease=None, now=None):
    now = now or datetime.now(timezone.utc)
    scope(config)
    end = timestamp(config['lease_until_utc'])
    if lease is not None:
        try:
            if any(config[k] != lease[k] for k in ('owner', 'subscription', 'resource_group')):
                raise ValueError('Lease owner differs')
            end = timestamp(lease['lease_until_utc'])
        except (ValueError, TypeError, KeyError):
            pass
    return now >= min(end, timestamp(config['hard_stop_utc']))


def token():
    query = urlencode({'api-version': '2018-02-01', 'resource': 'https://management.azure.com/'})
    request = Request('http://169.254.169.254/metadata/identity/oauth2/token?'+query, headers={'Metadata': 'true'})
    with build_opener(ProxyHandler({})).open(request, timeout=10) as response:
        return json.load(response)['access_token']


def delete_owned(config, bearer, opener=urlopen):
    target = scope(config)
    url = 'https://management.azure.com'+target+'?api-version=2021-04-01'
    headers = {'Authorization': 'Bearer '+bearer}
    try:
        with opener(Request(url, headers=headers), timeout=30) as response:
            live = json.load(response)
    except HTTPError as error:
        if error.code == 404:
            return 'absent'
        raise
    if live.get('id', '').lower() != target.lower() or live.get('tags', {}).get('sebs.parallel.owner') != config['owner']:
        raise ValueError('Live resource owner differs; deletion refused')
    with opener(Request(url, headers=headers, data=b'', method='DELETE'), timeout=30) as response:
        if response.status not in (200, 202, 204):
            raise RuntimeError('Group deletion was not accepted')
    return 'delete_requested'


def watchdog(config_path, lease_path):
    config = json.loads(Path(config_path).read_text())
    scope(config)
    while True:
        try:
            lease = json.loads(Path(lease_path).read_text())
        except (OSError, ValueError):
            lease = None
        if due(config, lease):
            try:
                print(json.dumps({'watchdog': delete_owned(config, token())}), flush=True)
                return
            except Exception as error:
                print(json.dumps({'watchdog': 'deletion_pending', 'error_type': type(error).__name__, 'http_status':getattr(error,'code',None)}), flush=True)
        time.sleep(15)


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('config')
    parser.add_argument('lease')
    args = parser.parse_args()
    watchdog(args.config, args.lease)
