"""Draw the observation chart from the raw queue CSV. Optional: matplotlib."""
import argparse
import csv
from pathlib import Path
import statistics

import matplotlib
matplotlib.use('Agg')
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator
from matplotlib.patches import Patch


def plot(source, destination):
    with source.open(encoding='utf-8', newline='') as stream:
        rows=list(csv.DictReader(stream))
    group=[r for r in rows if int(r['clients'])==8]
    example=sorted((r for r in group if int(r['repeat'])==3),key=lambda r:int(r['rank']))
    fig, (ax, right)=plt.subplots(2,1,figsize=(7.45,6.65),layout='constrained',
                                  gridspec_kw={'height_ratios':[1.15,1]})
    origin=min(float(r['submit_epoch']) for r in example)
    for row in example:
        rank=int(row['rank'])
        at=(float(row['submit_epoch'])-origin)*1000
        claim=(float(row['claim_epoch'])-origin)*1000
        ax.barh(rank,claim-at,left=at,height=.61,color='#b9cbd0',edgecolor='#607c85',lw=.6)
        ax.barh(rank,float(row['service_ms']),left=claim,height=.61,color='#146462')
    ax.set(yticks=range(1,9), ylim=(8.65,.35),xlim=(0,None),
           ylabel='Місце в черзі',xlabel='Час від першої реєстрації у групі, мс')
    ax.set_title('а) Послідовність виконання у третьому повторі',loc='left',fontsize=11)
    ax.legend(handles=[Patch(color='#b9cbd0',label='Очікування'),Patch(color='#146462',label='Виконання спроби')],loc='upper right',frameon=False,fontsize=9)
    for field, label, mark, color in [('queue_ms','Очікування у черзі','o','#293e5e'),('csv_ms','Формування CSV','s','#a55220')]:
        values=[[float(r[field]) for r in group if int(r['rank'])==pos] for pos in range(1,9)]
        mid=[statistics.median(v) for v in values]
        right.errorbar(range(1,9),mid,yerr=[[m-min(v) for m,v in zip(mid,values)],[max(v)-m for m,v in zip(mid,values)]],
                       color=color,label=label,marker=mark,markersize=4,capsize=3,lw=1.3)
    right.set(xticks=range(1,9),xlabel='Місце завдання в черзі',ylabel='Тривалість, мс',ylim=(0,None))
    right.set_title('б) Медіана та межі п’яти повторів',loc='left',fontsize=11)
    right.legend(frameon=False,loc='upper left',fontsize=9)
    for a in (ax,right):
        a.set_axisbelow(True)
        a.grid(axis='x' if a is ax else 'y',color='#d8dfe1',lw=.7)
        a.spines[['top','right']].set_visible(False)
    fig.savefig(destination,dpi=280)
    plt.close(fig)


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('source',type=Path)
    p.add_argument('destination',type=Path)
    args=p.parse_args()
    plot(args.source,args.destination)
