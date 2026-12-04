"""Saved public USD/CHF price evidence; no inferred credits or free discounts."""
from datetime import datetime,timezone
import json
from pathlib import Path
import urllib.parse
import urllib.request


def fetch(folder,currency,name,query):
    folder=Path(folder);path=folder/currency/(name+'.json');path.parent.mkdir(parents=True,exist_ok=True)
    if path.exists():return json.loads(path.read_text())
    url='https://prices.azure.com/api/retail/prices?'+urllib.parse.urlencode({'$filter':query,'currencyCode':"'"+currency+"'"})
    items=[];current=url;seen=set()
    while current:
        parsed=urllib.parse.urlsplit(current)
        if current in seen or parsed.scheme!='https' or parsed.hostname!='prices.azure.com' or parsed.port not in (None,443) or parsed.username:
            raise ValueError('Unexpected public price pagination')
        seen.add(current)
        with urllib.request.urlopen(current,timeout=60) as response:page=json.load(response)
        items+=page.get('Items',[]);current=page.get('NextPageLink')
    report={'source_url':url,'fetched_at':datetime.now(timezone.utc).isoformat(),'currency':currency,'items':items}
    path.write_text(json.dumps(report,indent=2)+'\n');return report


def one(items,predicate,unit):
    values=[i for i in items if predicate(i) and i.get('type')=='Consumption' and i.get('retailPrice',0)>0
            and i.get('unitOfMeasure')==unit]
    if not values:raise ValueError('Missing positive retail price: '+unit)
    date=max(i['effectiveStartDate'] for i in values);values=[i for i in values if i['effectiveStartDate']==date]
    if len(values)!=1:raise ValueError('Ambiguous price candidates: '+str([(v['productName'],v['skuName'],v['meterName']) for v in values]))
    return values[0]


def vm(items,size):
    return one(items,lambda r:r['armSkuName']==size and not any(w in (r['productName']+' '+r['skuName']+' '+r['meterName']).lower() for w in ('windows','spot','low priority')),'1 Hour')
