"""Standalone scientific figures from validated Azure aggregate JSON; no cloud calls."""
import argparse,json,math,os
from pathlib import Path

def plots(report,output):
 os.environ.setdefault('MPLCONFIGDIR','/tmp/sebs-azure-matplotlib')
 import matplotlib
 matplotlib.use('Agg')
 import matplotlib.pyplot as plt
 data=json.loads(Path(report).read_text());rows=data['rows'];output=Path(output);output.mkdir(parents=True,exist_ok=True)
 if len(rows)!=69:raise ValueError('Expected 69 validated configurations')
 colors={'functions':'#0072B2','vm':'#D55E00','vertical16':'#009E73','vertical32':'#CC79A7'}
 labels={'functions':'Functions, 4 GB','vm':'Physical VM workers','vertical16':'One 16-vCPU VM','vertical32':'One 32-vCPU VM'}
 plt.rcParams.update({'font.size':9,'axes.spines.top':False,'axes.spines.right':False,'savefig.bbox':'tight'})
 def save(fig,name):
  for fmt in ('png','pdf','svg'):fig.savefig(output/(name+'.'+fmt),dpi=180)
  plt.close(fig)
 def error(axis,values,x,color,label):
  ys=[r['mean_s'] for r in values];lo=[y-r.get('min_s',y) for r,y in zip(values,ys)];hi=[r.get('max_s',y)-y for r,y in zip(values,ys)]
  axis.errorbar(x,ys,yerr=[lo,hi],color=color,label=label,marker='o',capsize=2,linewidth=1.4,markersize=4)
 fig,axes=plt.subplots(2,3,figsize=(14,7))
 for col,q in enumerate(('q6','q1','q12')):
  ax=axes[0,col]
  for family in ('functions','vm'):
   values=sorted((r for r in rows if r['platform']==family and r['query']==q and r['mode']=='parallel'),key=lambda r:r['workers'])
   error(ax,values,[math.log2(r['workers']) for r in values],colors[family],labels[family])
   baseline=next(r for r in rows if r['platform']==family and r['query']==q and r['mode']=='single')
   ax.axhline(baseline['mean_s'],color=colors[family],linestyle='--',alpha=.6,label=labels[family]+' whole query')
  ax.set(title=q.upper()+' — distributed workers',xlabel='Concurrent worker limit',ylabel='Complete-query latency (s)')
  ax.set_xticks(range(6),['1','2','4','8','16','32']);ax.grid(alpha=.2)
  ax=axes[1,col]
  for family in ('vertical16','vertical32'):
   values=sorted((r for r in rows if r['platform']==family and r['query']==q and r['profile'].startswith('aggregate')),key=lambda r:int(r['profile'].rsplit('-t',1)[1]))
   error(ax,values,[math.log2(int(r['profile'].rsplit('-t',1)[1])) for r in values],colors[family],labels[family])
  control=next(r for r in rows if r['platform']=='vertical16' and r['query']==q and r['profile']=='small-memory-t2')
  ax.scatter([1],[control['mean_s']],color='#555555',marker='x',label='16 vCPU, small-memory control')
  ax.set(title=q.upper()+' — threads inside one VM',xlabel='DuckDB threads',ylabel='Complete-query latency (s)')
  ax.set_xticks(range(1,6),['2','4','8','16','32']);ax.grid(alpha=.2)
 axes[0,0].legend(fontsize=7);axes[1,0].legend(fontsize=7)
 fig.suptitle('Azure SF10: 69 configurations, three validated observations per configuration',fontsize=13)
 fig.text(.02,.015,'Means with sample min–max ranges, not confidence intervals. Cold/first-use samples included. Workers and threads are different controls.\nFunctions: 4 GB; worker containers: 3,008 MiB; 2 threads / 1,536 MB DuckDB per worker. Vertical aggregate containers: 24,064 MiB / 12,288 MB DuckDB.',fontsize=8)
 fig.tight_layout(rect=(0,.075,1,.95));save(fig,'azure-sql-parallel-latency')
 if all(r.get('modeled_backend_plus_blob_usd') is not None for r in rows):
  fig,axes=plt.subplots(1,3,figsize=(14,4.6));markers={'functions':'o','vm':'s','vertical16':'^','vertical32':'D'}
  for ax,q in zip(axes,('q6','q1','q12')):
   for family in colors:
    values=[r for r in rows if r['platform']==family and r['query']==q]
    ax.scatter([r['modeled_backend_plus_blob_usd'] for r in values],[r['mean_s'] for r in values],color=colors[family],marker=markers[family],label=labels[family],s=35,alpha=.85)
    for r in values:
     text=(str(r['workers']) if r['mode']=='parallel' else 'whole') if family in ('functions','vm') else r['profile'].rsplit('-t',1)[1]+('s' if r['profile'].startswith('small') else 't')
     ax.annotate(text,(r['modeled_backend_plus_blob_usd'],r['mean_s']),xytext=(3,3),textcoords='offset points',fontsize=6)
   ax.set_xscale('log');ax.set_yscale('log');ax.grid(alpha=.2)
   ax.set(title=q.upper(),xlabel='Modeled backend + Blob requests (USD/query)',ylabel='Primary mean latency (s)')
  axes[0].legend(fontsize=7)
  fig.suptitle('Azure SF10 latency–cost tradeoff: separate cost evidence, not an invoice',fontsize=12)
  fig.text(.02,.015,'Function costs: native-meter cohort; VM costs: prorated selected capacity incl. disks/IP. Blob requests: separate diagnostics. Driver, retention, logs, network and control costs excluded.\nNumeric labels: distributed workers; t: threads in one larger VM; s: small-memory control. Different allocations and cold/cache states are not resource-equivalent.',fontsize=8)
  fig.tight_layout(rect=(0,.12,1,.92));save(fig,'azure-sql-parallel-cost-tradeoff')
 print('Saved standalone figures:',output)

def main():
 a=argparse.ArgumentParser(description=__doc__);a.add_argument('--report',type=Path,required=True);a.add_argument('--output-dir',type=Path,required=True);x=a.parse_args();plots(x.report,x.output_dir)
if __name__=='__main__':main()
