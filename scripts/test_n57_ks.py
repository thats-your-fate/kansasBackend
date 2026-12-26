import json
from pathlib import Path
from subprocess import CompletedProcess
import tempfile
import unittest
from unittest.mock import patch

import kansas_common as common
import kansas_documents as docs

DOWN = CompletedProcess([], 2, '', 'psql: error: connection to server at private.example failed: Connection refused')
OK = CompletedProcess([], 0, '', '')


class ScanCheckpoint(unittest.TestCase):
    def run_scan(self, results, failure=None):
        with tempfile.TemporaryDirectory() as tmp, patch.object(docs, 'ROOT', Path(tmp)), \
                patch.object(docs, 'load_env'), patch.object(docs, 'R2'), \
                patch.object(docs, 'rows', return_value=[dict(id='1', checked_at=None, api14='15', kgs_kid='1')]), \
                patch.object(docs, 'process', return_value=('hash', 2, [1, 2])) as process, \
                patch('sys.argv', ['worker']), patch.object(common, 'pg_env', return_value={}), \
                patch('time.sleep'), patch('subprocess.run', side_effect=results) as run:
            if failure:
                with self.assertRaisesRegex(RuntimeError, failure) as caught:
                    docs.main()
                self.assertNotIn('private.example', str(caught.exception))
            else:
                docs.main()
                report = json.loads((Path(tmp) / 'data/kansas/documents/latest-run.json').read_text())
                self.assertEqual((report['checked'], report['imported'], report['failed']), (1, 2, 0))
            process.assert_called_once()
            self.assertEqual(run.call_count, len(results))
            self.assertEqual(len({c.kwargs['input'] for c in run.call_args_list}), 1)
            self.assertNotIn('error,failures', run.call_args.kwargs['input'])

    def test_disconnect_before_connect_retries_checkpoint_only(self):
        self.run_scan([DOWN, DOWN, OK])

    def test_outage_stays_failed_without_false_document_error(self):
        self.run_scan([DOWN]*3, 'connect_unavailable')

    def test_uncertain_commit_is_not_replayed(self):
        self.run_scan([CompletedProcess([], 2, '', 'server closed the connection unexpectedly')], 'connection_lost')

    def test_sql_failure_is_not_retried(self):
        self.run_scan([CompletedProcess([], 3, '', 'ERROR: private.example')], 'statement_failed')

    def test_partial_output_forbids_replay(self):
        self.run_scan([CompletedProcess([], 2, 'row', DOWN.stderr)], 'psql_failed')


if __name__ == '__main__':
    unittest.main()
