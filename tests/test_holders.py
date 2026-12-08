import unittest
from holders import snapshot,compare
from memes import address
A='0x'+'a'*40;B='0x'+'b'*40;C='0x'+'c'*40
def snap(entries):return snapshot('ethereum',{'holders':[dict(address=k,percent=v) for k,v in entries]},address)
class HolderTests(unittest.TestCase):
    def test_concentration(self):
        r=snap([(A,.3),(B,.1)])
        self.assertEqual(r['top1_share'],.3);self.assertIsNone(r['top5_share']);self.assertEqual(r['status'],'reported')
    def test_duplicate(self):self.assertEqual(snap([(A,.3),(A,.2)])['status'],'unavailable')
    def test_invalid_total(self):self.assertEqual(snap([(A,.8),(B,.7)])['status'],'unavailable')
    def test_matched_only(self):
        r=compare(snap([(A,.3),(B,.2)]),snap([(A,.4),(C,.1)]))
        self.assertEqual(r['matched'],1);self.assertAlmostEqual(r['changes'][0]['change_pp'],10)
        self.assertEqual(r['newly_reported'],1);self.assertEqual(r['no_longer_reported'],1)
