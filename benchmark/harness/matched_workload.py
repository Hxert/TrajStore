"""Predetermined paired workload, independent of measurements and layout."""
def select(queries):
    selected=[q for q in queries if q['template'] in ['T03','T11']]
    for template,mode in [('T01',None),('T02',None),('T06','full'),('T06','tail'),('T08',None),('T10',None)]:
        candidates=[q for q in queries if q['template']==template and (mode is None or q['mode']==mode)]
        selected.append(sorted(candidates,key=lambda q:q['qid'])[0])
    assert len(selected)==19 and len({q['qid'] for q in selected})==19
    return selected
