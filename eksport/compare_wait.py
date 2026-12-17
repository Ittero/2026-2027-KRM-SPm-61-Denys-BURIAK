import csv
from statistics import median, mean

with open('evidence/replicas_jobs.csv', encoding='utf-8') as f:
    data = list(csv.DictReader(f))
delay = []
for j in range(1, 7):
    group = [r for r in data if int(r['repeat']) == j
             and int(r['workers']) == 1]
    group.sort(key=lambda r: int(r['position']))
    assert [int(r['position']) for r in group] == list(range(1, 9))
    row = []
    for prev, cur in zip(group, group[1:]):
        a = float(cur['submit_epoch'])
        b = float(cur['claim_epoch'])
        end = float(prev['finish_epoch'])
        assert b >= max(a, end)
        row.append(1000 * (b - max(a, end)))
    delay.append(row)
errors = []
for j, row in enumerate(delay):
    train = delay[:j] + delay[j+1:]
    common = median(x for block in train for x in block)
    pos = list(map(median, zip(*train)))
    e1 = mean(abs(x-common) for x in row)
    e2 = mean(abs(x-y) for x, y in zip(row, pos))
    errors.append((mean(row), e1, e2))
    print(j+1, *(round(x, 3) for x in errors[-1]))
print('MAE', *(round(mean(c), 3) for c in zip(*errors)))
