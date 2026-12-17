"""Rebuild the two thesis plots from the recorded CSV files."""
import argparse
from pathlib import Path
import csv
from statistics import median
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

def plot(folder):
    def read(name):
        with (folder/name).open(encoding='utf-8') as stream:
            return list(csv.DictReader(stream))
    trials=read('replicas_trials.csv')
    jobs=read('replicas_jobs.csv')
    def save(fig,name):
        for ext in ['png','pdf']:
            fig.savefig(folder/(name+'.'+ext),dpi=325,bbox_inches='tight')
        plt.close(fig)
    fig,ax=plt.subplots(figsize=(7.3,3.4),layout='constrained')
    for rep in range(1,7):
        ordered=sorted([r for r in trials if int(r['repeat'])==rep],key=lambda r:int(r['workers']))
        ax.plot([0,1,2],[float(r['rate']) for r in ordered],color='#718a97',lw=.9,marker='o',ms=3)
    ws=[1,2,4]
    mids=[median(float(r['rate']) for r in trials if int(r['workers'])==w) for w in ws]
    ax.plot(range(3),mids,color='#142f49',lw=2.2,marker='s',label='Медіана шести серій')
    for x,y in enumerate(mids):ax.annotate(f'{y:.2f}',(x,y),xytext=(0,10),textcoords='offset points',ha='center',weight='bold')
    ax.set(xticks=range(3),xticklabels=ws,xlabel='Кількість виконавців',ylabel='Завершені експорти за секунду',ylim=(0,43))
    ax.grid(axis='y',alpha=.25);ax.legend(loc='upper left',frameon=False)
    save(fig,'replicas_rate')
    fig,ax=plt.subplots(figsize=(7.3,3.55),layout='constrained')
    for w,c,m in zip(ws,['#18334f','#a65013','#168071'],['o','s','^']):
        vals=[median(float(r['queue_ms']) for r in jobs if int(r['workers'])==w and int(r['position'])==i) for i in range(1,9)]
        ax.plot(range(1,9),vals,label=f'{w} вик.' ,marker=m,color=c,lw=1.8)
    ax.set(xticks=range(1,9),xticklabels=['1\nД','2\nК','3\nД','4\nК','5\nД','6\nК','7\nД','8\nК'],
           xlabel='Позиція реєстрації та клас вибірки (Д — довга, К — коротка)',ylabel='Медіана очікування, мс')
    ax.grid(axis='y',alpha=.25);ax.legend(frameon=False)
    save(fig,'replicas_wait')
    fig,ax=plt.subplots(figsize=(7.3,3.7),layout='constrained')
    chosen=[r for r in jobs if int(r['workers'])==4 and int(r['repeat'])==1]
    origin=min(float(r['submit_epoch']) for r in chosen)
    for r in chosen:
        slot=int(r['position'])
        start=(float(r['claim_epoch'])-origin)*1000
        end=(float(r['finish_epoch'])-origin)*1000
        sub=(float(r['submit_epoch'])-origin)*1000
        ax.plot([sub,start],[slot,slot],color='#8999a2',lw=1.4)
        ax.plot(sub,slot,'|',color='#52646f',ms=8)
        ax.plot([start,end],[slot,slot],lw=6,solid_capstyle='butt',color='#285777' if slot%2 else '#b35526')
    ax.set(yticks=range(1,9),yticklabels=[str(i)+(' Д' if i%2 else ' К') for i in range(1,9)],xlabel='Час від першої реєстрації, мс',ylabel='Позиція замовлення')
    ax.invert_yaxis();ax.grid(axis='x',alpha=.25)
    from matplotlib.lines import Line2D
    ax.legend(handles=[Line2D([0],[0],color='#8999a2',lw=1.4,label='Черга'),Line2D([0],[0],color='#285777',lw=4,label='Довга спроба'),Line2D([0],[0],color='#b35526',lw=4,label='Коротка спроба')],loc='upper center',bbox_to_anchor=(.5,1.17),ncol=3,frameon=False)
    save(fig,'replicas_timeline')

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('folder',type=Path)
    plot(p.parse_args().folder)
