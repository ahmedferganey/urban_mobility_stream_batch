"""Exercise the same export validator used after each bounded pass."""
import unittest
from unittest.mock import patch

from common.schemas import output_key
from replay.readback import results


class KafkaOutputTests(unittest.TestCase):
    def test_duplicate_identity_and_key(self):
        topic = 'bike_errors'
        plan = dict(run_id='r', pass_id='p', output_start={topic: {'0': 0}})
        value = dict(run_id='r', pass_id='p', partition=0, offset=7, reason='late')
        record = dict(key=output_key(topic, value), value=value)

        def export(*records):
            with patch('replay.readback.read', return_value=records):
                return list(results(None, topic, plan, {'0': len(records)}))

        self.assertEqual(export(record, record), [value])
        with self.assertRaisesRegex(ValueError, 'conflicting duplicate'):
            export(record, dict(record, value=dict(value, reason='invalid')))
        with self.assertRaisesRegex(ValueError, 'Kafka output key'):
            export(dict(record, key='wrong'))


if __name__ == '__main__':
    unittest.main()
