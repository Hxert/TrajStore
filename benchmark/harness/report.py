"""Generate an offline, filterable report from checked measurements only."""
import argparse
from collections import defaultdict
import csv
import html
import json
from pathlib import Path
from statistics import median

NAMES={'ts_dag':'TrajStore DAG','ts_flat':'TrajStore flat','postgres_shared':'PostgreSQL shared','postgres':'PostgreSQL plain','duckdb':'DuckDB','parquet':'Parquet','file_zstd':'JSONL + Zstd','agentfootprint_cas':'AgentFootprint CAS','agentfootprint_cas_zstd':'AgentFootprint CAS + Zstd','rstore_bu_k1_c256':'RStore BU k1/256','rstore_bu_k4_c256':'RStore BU k4/256','rstore_sh_k4_c256':'RStore shingles k4/256','rstore_bu_k4_c1024':'RStore BU k4/1024','ts_dag_no_text':'DAG 无文本候选索引','ts_flat_no_text':'flat 无文本候选索引'}
TASKS={'T01':'恢复指定 session 的全部已记录调用，包括输入、输出、元数据。','T02':'读取调用的元数据与顺序。','T03':'全库输入字符串的字面量检索，返回每个命中位置；不是语义检索。','T06':'恢复单次调用的完整输入或最后 k 条消息。','T08':'在指定 session 的输入中查找字符串。','T10':'按 session 统计调用数、有效输入数和输入字节数。','T11':'统计输入组成单元的复用：哈希、大小、出现次数和跨 session 数量。','T12':'查找指定工具被实际调用达到阈值的 session，重复调用分别计数。','T13':'查找发生模型切换的 session，并返回模型序列。','T14':'查找用户消息数达到阈值的 session，按数量排序。','T15':'检索记录状态属于给定列表的调用。','T16':'检索使用指定模型的 session。','T17':'在全部数据中检索同时实际使用工具 A 和 B 的 session。','T18':'按实际调用的工具种类数筛选 session。','T19':'返回调用量最多的 session 及调用、用户消息、工具调用和输入字节统计。','T20':'返回发生模型切换的 session ID。','T21':'按用户消息数量筛选 session，按 ID 排序。','T22':'检索指定状态码的调用。'}

def read(p,default=None): return json.loads(p.read_text()) if p.exists() else default
def lines(p): return [json.loads(x) for x in p.read_text().splitlines() if x] if p.exists() else []
def save(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')
def csvfile(path,rows):
    if not rows:return
    with path.open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)

def main(root):
    protocol=read(root/'protocol.json'); actions=root/'actions';data=[];queries=[];sens=[];failures=read(root/'failures.json',[])
    for method in protocol['methods']:
        b=read(actions/f'build_{method}'/'build.json',{});s=read(actions/f'session_{method}'/'summary.json',{})
        receipt=read(actions/f'session_{method}'/'receipt.json',{})
        passed=bool(receipt.get('passed') and s.get('status')=='passed')
        peaks=s.get('memory_observation',{}).get('phase_peaks',{});after=s.get('after_idle_2s',{})
        native=s.get('native_ready',{})
        row=dict(method=method,name=NAMES[method],passed=passed,store_gib=b.get('store_bytes',0)/2**30,build_seconds=b.get('ready_seconds'),
            launch_ready_ms=s.get('open_ms'),native_open_ms=native.get('open_seconds',0)*1000 if native else None,
            analytics_prepare_ms=native.get('analytics_prepare_seconds',0)*1000 if native else None,
            query_peak_anon_mib=peaks.get('query',{}).get('anon_shmem_bytes',0)/2**20,
            query_peak_rss_sum_mib=peaks.get('query',{}).get('rss_sum_bytes',0)/2**20,
            idle_pss_mib=after.get('all_process_pss_bytes',0)/2**20 if after.get('all_process_pss_bytes') is not None else None,
            idle_anon_mib=after.get('anon_shmem_bytes',0)/2**20,
            action_kernel_peak_mib=s.get('after_close',{}).get('cgroup_peak_bytes',0)/2**20,
            build_peak_anon_mib=max([x.get('anon_shmem_bytes',0) for x in b.get('memory_observation',{}).get('phase_peaks',{}).values()] or [0])/2**20,
            checks=s.get('full_output_checks',0))
        data.append(row)
        if passed:
            for r in lines(actions/f'session_{method}'/'measurements.jsonl'):
                q=r['query'];queries.append(dict(method=method,qid=q['qid'],template=q['template'],mode=q['mode'],elapsed_ms=r['elapsed_ms'],cpu_ms=r['cpu_ms'],output_bytes=r['output']['bytes'],output_rows=r['output']['rows']))
    for folder in sorted(actions.glob('session_*_cache*')):
        s=read(folder/'summary.json',{});receipt=read(folder/'receipt.json',{})
        if not (receipt.get('passed') and s.get('status')=='passed'):continue
        method=s['method'];b=read(actions/f'build_{method}'/'build.json',{})
        peaks=s['memory_observation']['phase_peaks'];ms=lines(folder/'measurements.jsonl')
        cycles=defaultdict(list)
        for r in ms:cycles[r['cycle']].append(r)
        for cycle,measurements in cycles.items():
            sens.append(dict(method=method,name=NAMES[method],cache_mib=s['page_cache_mib'],lookup_mib=s['lookup_cache_mib'],text_index=not method.endswith('_no_text'),cycle=cycle,
                total_ms=sum(r['elapsed_ms'] for r in measurements),cpu_ms=sum(r['cpu_ms'] for r in measurements),
                t03_ms=sum(r['elapsed_ms'] for r in measurements if r['query']['template']=='T03'),t11_ms=sum(r['elapsed_ms'] for r in measurements if r['query']['template']=='T11'),
                store_gib=b.get('store_bytes',0)/2**30,launch_ready_ms=s['open_ms'],
                analytics_prepare_ms=s.get('native_ready',{}).get('analytics_prepare_seconds',0)*1000,
                analytical_index_accounted_mib=s.get('native_ready',{}).get('inspect',{}).get('analytical_index_accounted_bytes',0)/2**20,
                query_peak_anon_mib=peaks.get('query',{}).get('anon_shmem_bytes',0)/2**20,
                idle_pss_mib=s['after_idle_2s'].get('all_process_pss_bytes',0)/2**20,
                idle_anon_mib=s['after_idle_2s']['anon_shmem_bytes']/2**20,requests=len(measurements)))
    analysis=[]
    pg={r['qid']:r for r in queries if r['method']=='postgres_shared'}
    for method in ['ts_dag','ts_flat']:
        for t in ['T03','T11']:
            matched=[r for r in queries if r['method']==method and r['template']==t and r['qid'] in pg and pg[r['qid']]['elapsed_ms']>0]
            if matched:
                ratio=median(r['elapsed_ms']/pg[r['qid']]['elapsed_ms'] for r in matched)
                analysis.append(f"{NAMES[method]} 的 {t}：逐条匹配 PostgreSQL shared 后，延时比的中位数为 {ratio:.3f} 倍（小于 1 更快），共 {len(matched)} 条请求。")
        sweep=[r for r in sens if r['method']==method and r['cycle']==1 and r['lookup_mib']==64]
        if len(sweep)>1:
            lo=next((r for r in sweep if r['cache_mib']==0),None);hi=next((r for r in sweep if r['cache_mib']==2048),None)
            if lo and hi:
                change=(hi['total_ms']/lo['total_ms']-1)*100
                analysis.append(f"{NAMES[method]} 从 0 提高到 2048 MiB 缓存预算，第二遍选定工作负载总延时变化 {change:+.1f}%，查询后 PSS 从 {lo['idle_pss_mib']:.1f} 变为 {hi['idle_pss_mib']:.1f} MiB；这两个设置复用同一数据库，因此磁盘大小相同。")
            normal=next((r for r in sweep if r['cache_mib']==512),None)
            no=next((r for r in sens if r['method']==method+'_no_text' and r['cache_mib']==512 and r['cycle']==1),None)
            if normal and no:
                analysis.append(f"{NAMES[method]} 在 512 MiB 预算下关闭文本候选索引，空间变化 {(no['store_gib']/normal['store_gib']-1)*100:+.1f}%，第二遍 T03 总时间变为 {no['t03_ms']/normal['t03_ms']:.2f} 倍。")
    for method in ['ts_dag','ts_flat']:
        points=[r for r in sens if r['method']==method and r['cache_mib']==512 and r['cycle']==1]
        low=next((r for r in points if r['lookup_mib']==8),None);high=next((r for r in points if r['lookup_mib']==512),None)
        if low and high:
            analysis.append(f"{NAMES[method]} 固定数据页缓存 512 MiB，索引页缓存从 8 提高到 512 MiB，第二遍总时间变化 {(high['total_ms']/low['total_ms']-1)*100:+.1f}%，查询后 PSS 从 {low['idle_pss_mib']:.1f} 到 {high['idle_pss_mib']:.1f} MiB。")
        points=[r for r in sens if r['method']==method and r['cycle']==1]
        if points:
            fastest=min(r['total_ms'] for r in points)
            candidate=min((r for r in points if r['total_ms']<=fastest*1.05),key=lambda r:r['idle_pss_mib'])
            analysis.append(f"{NAMES[method]} 的后续复核候选：数据页缓存 {candidate['cache_mib']} MiB、索引页缓存 {candidate['lookup_mib']} MiB。在本次保留索引的测试点中，它处于最快结果的 5% 以内，且驻留 PSS 最低；这只是单次测试的工程筛选，尚不固定为默认值。")
    summary=dict(protocol=protocol,main=data,queries=queries,sensitivity=sens,failures=failures,analysis=analysis,
        correct_main_methods=sum(r['passed'] for r in data),sensitivity_successful_settings=len(sens)//2)
    save(root/'summary.json',summary);csvfile(root/'main_metrics.csv',data);csvfile(root/'query_metrics.csv',queries);csvfile(root/'sensitivity_metrics.csv',sens)
    doc='''# 1000 档主实验与 TrajStore 灵敏性分析\n\n打开 [交互报告](interactive_report.html) 可筛选方法、任务和指标，并查看每条请求。\n\n本次保留 DAG 和 flat，13 个主配置各建库一次、每条主请求执行一次；灵敏性每设置启动一次，在同一进程内执行两遍固定子集。不是多次独立重复实验，不报告置信区间。\n\n'''
    doc+=f"完整正确性通过的主配置：{summary['correct_main_methods']}/13；完成的灵敏性设置：{summary['sensitivity_successful_settings']}/18。失败记录：{len(failures)}。\n\n"
    doc+='\n'.join('- '+s for s in analysis)+'\n\n'
    doc+='启动到可查询包含进程启动、Store 打开和本次分析索引准备；报告另列后两项。查询计时包含完整结果序列化与输出，不包含输出 SHA 校验。普通缓存预算不包括 redb 缓存、分析索引或进程开销。零缓存不是零内存。缓存预算变化不会改变磁盘文件。\n\n内存主图使用查询阶段 cgroup 匿名页与共享内存的采样峰值，以及查询后 PSS；文件缓存仍计入总资源限制。PostgreSQL 共享页可能在 RSS 求和中重复计算，因此不把 RSS 求和当作实际物理占用。采样峰值可能漏掉小于 10 ms 的尖峰，整个会话的内核峰值另列。\n\n分析任务中的 session 用户消息数是其各次已记录输入上下文中 user 消息数的最大值，不累加重复历史，也不是推测出来的实际对话总轮数。原来讨论但尚未实现的工具定义/未调用等问题不伪装成已测试任务。\n\n'
    doc+='\n'.join(f'- **{t}**：{desc}' for t,desc in TASKS.items())+'\n'
    if failures:doc+='\n失败只属于对应配置/阶段，详见 failures.json。未通过完整结果检查的配置不参与查询排名。\n'
    (root/'README.md').write_text(doc)
    payload=json.dumps(dict(**summary,names=NAMES,tasks=TASKS),ensure_ascii=False).replace('</','<\\/')
    (root/'interactive_report.html').write_text(HTML.replace('__DATA__',payload))
    assert (root/'interactive_report.html').stat().st_size>1000

HTML=r'''<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>TrajStore · 1000 档实验</title><style>
body{font:15px/1.7 system-ui,sans-serif;background:#f2f5f8;color:#17324a;margin:0}main{max-width:1360px;margin:auto;padding:32px}h1{font-size:34px}h2{margin-top:40px}section{background:white;border-radius:16px;padding:24px;margin:22px 0;box-shadow:0 2px 12px #19374a0b}select,button{font:inherit;padding:6px;margin:4px;border:1px solid #bdd0dd;border-radius:5px}table{border-collapse:collapse;font-size:13px;width:100%}td,th{text-align:right;padding:8px;border-bottom:1px solid #e1e7ed}td:first-child,th:first-child{text-align:left}.scroll{overflow:auto}svg{width:100%;min-width:680px;height:auto}label{display:inline-block;margin:4px 12px 4px 0}input{accent-color:#007f88}.note{color:#4d677d}.bad{color:#b52b30}.bar:hover,.point:hover{stroke:#072f45;stroke-width:3;opacity:1}.cards{display:flex;gap:30px;flex-wrap:wrap}.card{font-size:24px}.card small{display:block;font-size:13px}.explain{border-left:3px solid #07909b;padding-left:15px}.muted{opacity:.25}a{color:#007f88}#tip{position:fixed;display:none;background:#123249;color:white;padding:12px;border-radius:7px;pointer-events:none;max-width:450px;white-space:pre-line;z-index:9}button{cursor:pointer}</style><main>
<p>TRAJSTORE / REPAIRED CURRENT VERSION</p><h1>1000 档：主实验与内存取舍</h1><p>1000 条轨迹 · 62,089 次调用 · 8 核 / 16 GiB · 各主方法一次</p><div class="cards" id="cards"></div>
<section><h2>实验怎么做</h2><p>复用校验通过的完整规范数据。每种方法单独转换、建库、建索引，再启动一个持续进程执行相同顺序的查询。原 84 条请求加上当前已实现的分析任务；每条结果逐字节核验。启动与查询分开计时，PostgreSQL 服务端和客户端合计受 16 GiB 限制。</p><p class="note">仅一次运行，没有误差条或显著性结论；首次查询指完成就绪后的第一次工作负载，不代表操作系统冷缓存。失败方法不会混入查询排名。磁盘为可服务的数据库/文件及索引，不包括公共源数据和导入暂存。</p><div id="conclusions"></div><p><a href="README.md">说明</a> · <a href="protocol.json">冻结协议</a> · <a href="main_metrics.csv">主指标 CSV</a> · <a href="query_metrics.csv">逐请求 CSV</a> · <a href="sensitivity_metrics.csv">灵敏性 CSV</a></p></section>
<section><h2>方法与资源</h2><div id="methods"></div><button id="all">全部方法</button><button id="focus">DAG / flat / PG shared / Parquet</button><p>指标 <select id="metric"><option value="store_gib">存储空间 GiB</option><option value="build_seconds">建库到就绪 秒</option><option value="launch_ready_ms">启动到可查询 ms</option><option value="query_peak_anon_mib">查询匿名页与共享内存峰值 MiB</option><option value="idle_pss_mib">查询后 PSS MiB</option><option value="build_peak_anon_mib">建库匿名页与共享内存峰值 MiB</option></select></p><div id="resource"></div><p class="explain">空间图衡量实际服务所需文件。建库只需初次导入或重建时执行；启动则发生在进程重新打开数据库时。TrajStore 的分析索引每次新进程按需重新准备，已计入启动到可查询，详细表中单列。查询峰值与查询后驻留内存衡量不同问题；PSS 对共享页分摊，适合与 PostgreSQL 比较。普通缓存设置不是总内存限制。</p><div class="scroll" id="mainTable"></div></section>
<section><h2>各查询任务的速度</h2><p>任务 <select id="task"></select> <select id="queryMetric"><option value="elapsed_ms">端到端延时 ms</option><option value="cpu_ms">cgroup CPU 时间 ms</option></select></p><p id="taskDesc"></p><div id="queryChart"></div><p class="explain">柱子是同一任务不同参数请求的中位数，不是同一查询多次重复的平均值。查询输出量越大，序列化和传输成本也越高；下表保留每个请求的结果量。CPU 时间是所有核累计值，可以大于墙钟延时。比较具体差距应对齐 qid，不跨参数混比。</p><div class="scroll" id="queryTable"></div></section>
<section><h2>更多内存能换来多少速度</h2><p>布局 <select id="layout"><option value="ts_dag">DAG</option><option value="ts_flat">flat</option></select> <select id="cycle"><option value="1">同进程第二遍</option><option value="0">就绪后第一遍</option></select> <select id="sMetric"><option value="total_ms">选定工作负载总时间 ms</option><option value="t03_ms">T03 总时间 ms</option><option value="t11_ms">T11 时间 ms</option></select></p><div id="sensitivity"></div><p class="explain">横轴为完成两遍查询后的实测 PSS，纵轴为选定工作负载耗时；越靠左下越好。标签是数据页 / 索引页缓存预算，不能当成实际内存。蓝色保留文本候选索引，橙色关闭索引；悬停可看实际存储空间。缓存预算扫描复用相同磁盘文件；关闭索引才改变空间。两遍都在同一进程，第二遍能显示复用缓存的收益，不能当成独立重复。</p><div class="scroll" id="sensTable"></div></section>
<section><h2>完整性与失败记录</h2><pre id="failures"></pre><p>内核内存峰值包括启动和输出校验，不能直接称作纯查询峰值。10 ms 采样可能漏掉短尖峰。若某配置失败，其已有的建库信息保留，但不把未验证的查询数据当作可比较成绩。</p></section></main><div id="tip"></div><script>
const D=__DATA__;const $=id=>document.getElementById(id);const fmt=x=>x==null?'—':Number(x).toLocaleString('zh-CN',{maximumFractionDigits:2});const esc=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));let selected=new Set(D.main.map(x=>x.method));const med=a=>{a=[...a].sort((x,y)=>x-y);return a.length?(a[Math.floor((a.length-1)/2)]+a[Math.floor(a.length/2)])/2:0};
$('cards').innerHTML=`<div class="card">${D.correct_main_methods} / 13<small>主配置完整正确性通过</small></div><div class="card">${D.protocol.requests_per_method}<small>每方法主请求数</small></div><div class="card">${D.sensitivity_successful_settings} / 18<small>灵敏性设置完成</small></div>`;
$('conclusions').innerHTML=D.analysis.map(x=>`<p>${esc(x)}</p>`).join('');$('failures').textContent=JSON.stringify(D.failures,null,2);$('methods').innerHTML=D.main.map(x=>`<label><input type="checkbox" checked value="${x.method}">${esc(x.name)}</label>`).join('');$('methods').onchange=e=>{e.target.checked?selected.add(e.target.value):selected.delete(e.target.value);render()};
function choose(list){selected=new Set(list);document.querySelectorAll('#methods input').forEach(x=>x.checked=selected.has(x.value));render()};$('all').onclick=()=>choose(D.main.map(x=>x.method));$('focus').onclick=()=>choose(['ts_dag','ts_flat','postgres_shared','parquet']);
$('task').innerHTML=Object.keys(D.tasks).map(t=>`<option ${t==='T03'?'selected':''}>${t}</option>`).join('');
function table(id,rows,cols){$(id).innerHTML='<table><thead><tr>'+cols.map(c=>'<th>'+c[1]+'</th>').join('')+'</tr></thead><tbody>'+rows.map(r=>'<tr>'+cols.map(([k])=>'<td>'+esc(typeof r[k]==='number'?fmt(r[k]):r[k]??'—')+'</td>').join('')+'</tr>').join('')+'</tbody></table>'}
function bar(id,rows){let max=Math.max(1,...rows.map(r=>r.value)),h=rows.length*35+35;$(id).innerHTML=`<svg viewBox="0 0 1120 ${h}">`+rows.map((r,i)=>`<text x="245" y="${i*35+23}" text-anchor="end" font-size="13">${esc(r.label)}</text><rect class="bar" x="260" y="${i*35+7}" width="${r.value/max*700}" height="23" rx="3" fill="${r.method.startsWith('ts_')?'#008b95':'#7c99b0'}" data-tip="${esc(r.tip)}"/><text x="${270+r.value/max*700}" y="${i*35+23}" font-size="13">${fmt(r.value)}</text>`).join('')+'</svg>'}
function render(){let rows=D.main.filter(r=>selected.has(r.method));let metric=$('metric').value;bar('resource',rows.filter(r=>r[metric]!=null).map(r=>({label:r.name,value:r[metric],method:r.method,tip:r.name+'\n'+metric+': '+fmt(r[metric])+'\n查询通过: '+r.passed})));table('mainTable',rows,[['name','方法'],['passed','查询通过'],['store_gib','空间 GiB'],['build_seconds','建库 秒'],['launch_ready_ms','启动就绪 ms'],['native_open_ms','原生打开 ms'],['analytics_prepare_ms','分析准备 ms'],['query_peak_anon_mib','查询峰值 anon MiB'],['idle_pss_mib','驻留 PSS MiB'],['action_kernel_peak_mib','整会话内核峰值 MiB']]);
let task=$('task').value,qm=$('queryMetric').value,qr=D.queries.filter(r=>selected.has(r.method)&&r.template===task);$('taskDesc').textContent=D.tasks[task];bar('queryChart',rows.filter(r=>r.passed&&qr.some(q=>q.method===r.method)).map(r=>({label:r.name,value:med(qr.filter(q=>q.method===r.method).map(q=>q[qm])),method:r.method,tip:r.name+'\n'+task+' 参数请求中位数\n请求数: '+qr.filter(q=>q.method===r.method).length})));table('queryTable',qr.map(r=>({...r,name:D.names[r.method]})),[['name','方法'],['qid','请求'],['mode','模式'],['elapsed_ms','延时 ms'],['cpu_ms','CPU ms'],['output_rows','结果行'],['output_bytes','输出字节']]);
let sr=D.sensitivity.filter(r=>r.method.startsWith($('layout').value)&&r.cycle===Number($('cycle').value)),sm=$('sMetric').value,mx=Math.max(1,...sr.map(r=>r.idle_pss_mib)),my=Math.max(1,...sr.map(r=>r[sm]));$('sensitivity').innerHTML='<svg viewBox="0 0 1120 500"><path d="M90 30V430H1080" fill="none" stroke="#8294a5"/><text x="510" y="485">查询后 PSS（MiB）</text><text x="95" y="20">'+esc(sm)+'</text>'+[0,.25,.5,.75,1].map(t=>`<text x="78" y="${435-t*380}" text-anchor="end" font-size="12">${fmt(t*my)}</text><path d="M90 ${430-t*380}H1080" stroke="#edf1f5"/><text x="${90+t*940}" y="455" font-size="12">${fmt(t*mx)}</text>`).join('')+sr.map(r=>{let x=90+r.idle_pss_mib/mx*940,y=430-r[sm]/my*380;return `<circle class="point" cx="${x}" cy="${y}" r="8" fill="${r.text_index?'#008b95':'#dc7836'}" data-tip="${esc(r.name+'\n数据缓存 '+r.cache_mib+' MiB / 索引缓存 '+r.lookup_mib+' MiB\n驻留 PSS '+fmt(r.idle_pss_mib)+' MiB\n空间 '+fmt(r.store_gib)+' GiB\n'+sm+' '+fmt(r[sm]))}"/><text x="${x+10}" y="${y-8}" font-size="12">${r.cache_mib}/${r.lookup_mib}</text>`}).join('')+'</svg>';table('sensTable',sr,[['name','布局 / 索引'],['cache_mib','数据缓存 MiB'],['lookup_mib','索引缓存 MiB'],['store_gib','空间 GiB'],['idle_pss_mib','驻留 PSS MiB'],['query_peak_anon_mib','查询峰值 anon MiB'],['analytical_index_accounted_mib','分析索引估算 MiB'],['total_ms','总查询 ms'],['t03_ms','T03 ms'],['t11_ms','T11 ms']]);}
['metric','task','queryMetric','layout','cycle','sMetric'].forEach(id=>$(id).onchange=render);document.onpointermove=e=>{let t=e.target.dataset.tip;if(t){$('tip').textContent=t;$('tip').style.display='block';$('tip').style.left=Math.min(e.clientX+14,innerWidth-460)+'px';$('tip').style.top=Math.min(e.clientY+14,innerHeight-180)+'px'}else $('tip').style.display='none'};render();</script></html>'''

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--root',type=Path,required=True);a=p.parse_args();main(a.root)
