import copy
import importlib.util
import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]


def module(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / 'tools' / (name + '.py'))
    obj = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(obj)
    return obj


class DeliveryTests(unittest.TestCase):
    def test_schedule_keeps_main_sensitivity_and_verification_distinct(self):
        launcher = module('benchmark')
        schedule = launcher.actions()
        self.assertEqual(len(schedule), 50)
        self.assertEqual(sum(x['kind']=='build' for x in schedule), 15)
        self.assertEqual(sum(x['kind']=='session' and not x.get('sensitivity') for x in schedule), 13)
        self.assertEqual(sum(x['kind']=='session' and x.get('sensitivity',False) for x in schedule), 18)
        self.assertEqual(sum(x['kind']=='verify' for x in schedule), 4)
        self.assertEqual(len(launcher.actions(True)), 28)

    def test_missing_or_changed_measurements_are_rejected(self):
        checker = module('check_artifact')
        data = json.loads((ROOT / 'evidence/metrics.json').read_text())
        checker.check_metrics(data)
        missing = copy.deepcopy(data)
        missing['queries'].pop()
        with self.assertRaises(AssertionError):
            checker.check_metrics(missing)
        changed = copy.deepcopy(data)
        changed['queries'][0]['elapsed_ms'] += 1
        with self.assertRaises(AssertionError):
            checker.check_metrics(changed)

    def test_private_parameters_are_absent_from_public_query_catalog(self):
        data = json.loads((ROOT / 'evidence/metrics.json').read_text())
        allowed = {'qid', 'template', 'mode', 'selectivity_class'}
        for row in data['query_catalog']:
            self.assertLessEqual(set(row), allowed)


if __name__ == '__main__':
    unittest.main()
