import unittest
import etl_activity as a
class ActivityTests(unittest.TestCase):
    def test_stage_events_and_snapshot(self):
        a.begin(); a.event('silver','normalizing'); a.sample('silver',[{'term':'abc'}]); a.event('silver','done','completed'); a.finish('completed')
        s=a.snapshot(); self.assertEqual(s['stages']['silver'],'completed'); self.assertEqual(len(s['events']),2); self.assertEqual(s['samples']['silver'][0]['term'],'abc'); s['events'].clear(); self.assertEqual(len(a.snapshot()['events']),2)
    def test_new_run_resets(self):
        a.begin(); a.event('gold','done','completed'); a.begin(); self.assertEqual(a.snapshot()['events'],[])
