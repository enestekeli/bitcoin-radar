import unittest,tempfile
from pathlib import Path
from system_log import configure,event,LOG
class SystemLogTests(unittest.TestCase):
    def test_sanitized_bounded_log(self):
        with tempfile.TemporaryDirectory() as d:
            configure(d)
            try:
                event('live','reconnecting','HTTPError')
                s=(Path(d)/'radar.log').read_text()
                self.assertIn('live reconnecting HTTPError',s)
                self.assertEqual(LOG.handlers[0].backupCount,3)
                self.assertEqual(LOG.handlers[0].maxBytes,2000000)
            finally:
                for h in list(LOG.handlers):LOG.removeHandler(h);h.close()
