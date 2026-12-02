import json
import os
from pathlib import Path
import tempfile
import unittest

from benchmark_recovery import prepare, verify_stage, check, canonical_row, oracle, Native, validated_report
from trajectory_analytics import facts


def fixture():
    calls=[]
    for cid,source,rid,model,tools,turns,valid in [
        (1,'s','a','m1',['Read','Write','Read'],2,True),
        (2,'s','b','m2',[],1,False),
        (3,'s','a','m2',['Write'],3,True),
        (4,'other','a','m3',['Read'],8,True),
        (5,'s','zero','m1',[],0,True),
        (6,'s','A_a','m2',['Read'],1,True),
        (7,'s','a-A','m2',['Read'],1,True),
        (8,'s','针','m2',['Read'],1,True),
    ]:
        calls.append(dict(source=source,trajectory_key=rid,call_key=f'call{cid}',source_sequence=cid,
            external_cid=cid,valid=valid,timestamp=None,
            input={'model':model,'messages':[{'role':'user','content':'error aa 针 function'} for _ in range(turns)],
                   'tools':[{'name':'defined_only'}], '':'', 'unknown':{'literal':'keep % _ \\ exact'}},
            output={'response_data':{'content':[{'type':'tool_use','name':t} for t in tools]}},
            metadata={'status':429 if cid%2 else 'timeout','keep':{'arbitrary':[None,True,False]}}))
    calls[-1]['metadata']={'export_fields':{'status':429,'model':'export-fallback'}}
    return calls


class RecoveryTests(unittest.TestCase):
    def test_tool_occurrences_and_actual_user_messages(self):
        c=fixture()[0]; f,t=facts(c['input'],c['output'],c['metadata'])
        self.assertEqual(dict(t),{'Read':2,'Write':1});self.assertEqual(f['user_messages'],2)
        self.assertEqual(f['status'],'429');self.assertNotIn('defined_only',t)

    def test_reject_unresolved_payload_and_missing_record(self):
        c=fixture()[0];c['input']={'path':'x','json_pointer':'/request'}
        with self.assertRaises(ValueError):canonical_row(c)
        del c['input']
        with self.assertRaises(ValueError):canonical_row(c)

    def test_preparation_preserves_parts_and_rejects_tampering(self):
        from trajectory_prepare import parquet_rows
        with tempfile.TemporaryDirectory() as tmp:
            tmp=Path(tmp);source=tmp/'source.jsonl';source.write_text('\n'.join(json.dumps(c) for c in fixture())+'\n')
            root=tmp/'stage';prepare(source,root);m=verify_stage(root)
            self.assertEqual(m['calls'],8)
            self.assertEqual({r['part_kind'] for r in parquet_rows(root/'members.parquet')},{'m','k'})
            self.assertTrue(all(len(r['digest'])==64 for r in parquet_rows(root/'parts.parquet')))
            with self.assertRaises(FileExistsError):prepare(source,root)
            with (root/'canonical.jsonl').open('a') as f:f.write(' \n')
            with self.assertRaisesRegex(ValueError,'stage changed'):verify_stage(root)

    def test_oracle_hand_calculated_analytics(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'source.jsonl';path.write_text('\n'.join(json.dumps(c) for c in fixture())+'\n')
            from trajectory_core import Sink,dumps
            expected=Sink(verify=True);expected.write(dumps({'rid':'a','tool_count':2})+'\n')
            self.assertEqual(oracle(path,dict(template='T12',mode='',source='s',tool_name='Read',threshold=2)),expected.result())
            expected=Sink(verify=True);expected.write(dumps({'rid':'a','dialogue_turns':3})+'\n')
            self.assertEqual(oracle(path,dict(template='T21',mode='',source='s',min_turns=2)),expected.result())

    @unittest.skipUnless(os.environ.get('TRAJ_RECOVERY_BINARY'),'set TRAJ_RECOVERY_BINARY for backend integration')
    def test_all_supported_local_backends_match_full_source_oracle(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp=Path(tmp);source=tmp/'source.jsonl';source.write_text('\n'.join(json.dumps(c) for c in fixture())+'\n')
            root=tmp/('stage_'+tmp.name);prepare(source,root)
            methods=os.environ.get('TRAJ_RECOVERY_METHODS','dag flat file_zstd duckdb parquet').split()
            report=check(root,os.environ['TRAJ_RECOVERY_BINARY'],tmp/'validation',methods)
            errors=[r for r in report['checks'] if not r['passed']]
            self.assertTrue(report['passed'],json.dumps({'methods':report['methods'],'errors':errors},indent=2))
            self.assertFalse(report['performance_comparable'])
            self.assertTrue(validated_report(report))
            # A long-lived worker must also work without explicit preparation.
            for method in ['dag','flat']:
                if method not in methods: continue
                worker=Native(os.environ['TRAJ_RECOVERY_BINARY'],root/'stores'/('trajstore_'+method),'auto',prepare_analytics=False)
                try:
                    self.assertFalse(worker.ready['inspect']['analytical_indexes_ready'])
                    q=dict(template='T12',mode='',source='s',tool_name='Read',threshold=2)
                    first,stats=worker.query(q);second,stats2=worker.query(q)
                    self.assertEqual(first,oracle(root/'canonical.jsonl',q));self.assertEqual(first,second)
                    self.assertEqual(stats2['analytics_prepare_us'],0)
                finally:worker.close()

    def test_status_only_report_is_not_accepted(self):
        self.assertFalse(validated_report({'passed':True,'status':'ok','elapsed_ms':0.02}))


if __name__=='__main__':unittest.main()
