"""Generate thesis figures from the two raw experimental protocols."""
import argparse
import csv
import statistics
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

COLORS=['#254a67','#ad541f']
MARKERS=['o','s']
def read(path):
    with path.open(newline='') as f:
        return list(csv.DictReader(f))
def save(fig,root,name):
    for ext in ['png','pdf']:
        fig.savefig(root/(name+'.'+ext),dpi=230,bbox_inches='tight')
    plt.close(fig)
def draw(root):
    scale=read(root/'scale_runs.csv');dispatch=read(root/'dispatch_runs.csv')
    plt.rcParams.update({'font.size':10,'axes.spines.top':False,'axes.spines.right':False})
    fig,axs=plt.subplots(1,2,figsize=(7,3.25),layout='constrained')
    for ax,metric,title in zip(axs,('peak_MiB','seconds'),('а) Пікова пам’ять, MiB','б) Тривалість, с')):
        for j,(mode,label) in enumerate([('all','Повне читання'),('batch','Порція 1024')]):
            x=[250,500,1000]; m=[];lower=[];upper=[]
            for k in x:
                a=[float(r[metric]) for r in scale if int(r['records'])==1000*k and r['mode']==mode]
                center=statistics.median(a);m.append(center);lower.append(center-min(a));upper.append(max(a)-center)
            ax.errorbar(x,m,yerr=[lower,upper],color=COLORS[j],marker=MARKERS[j],capsize=3,label=label)
        ax.set(title=title,xlabel='Кількість записів, тис.',xticks=x,ylim=(0,None))
        ax.grid(axis='y',alpha=.22)
    axs[0].legend(fontsize=8,loc='upper left')
    save(fig,root,'scale_figure')
    fig,axs=plt.subplots(1,3,figsize=(7.15,3.4),sharey=True,layout='constrained')
    for ax,n in zip(axs,(1,4,8)):
        pairs=[]
        for rep in range(1,7):
            pair=[statistics.median(float(r['total_ms']) for r in dispatch if
                int(r['clients'])==n and int(r['repeat'])==rep and r['dispatch']==mode)
                for mode in ('poll','signal')]
            ax.plot([0,1],pair,color='#778799',alpha=.7,linewidth=1.35)
            for j,y in enumerate(pair):
                ax.scatter(j,y,s=16,marker=MARKERS[j],color=COLORS[j],zorder=3)
            pairs.append(pair)
        ax.set(title=f'Клієнтів: {n}',xticks=[0,1],xticklabels=['Період.','Сигнал'],xlim=(-.18,1.18),ylim=(0,None))
        ax.grid(axis='y',alpha=.22)
    axs[0].set_ylabel('Медіана часу групи, мс')
    save(fig,root,'dispatch_figure')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('evidence',type=Path);draw(p.parse_args().evidence)
