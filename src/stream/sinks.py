import json
from pyflink.common import Row, Types
from common.schemas import output_key


def encode(record, plan):
    value = dict(record)
    topic = value.pop("topic")
    value.pop("end_ms", None)
    value.update(run_id=plan["run_id"], pass_id=plan["pass_id"], schema_version=1)
    key = output_key(topic, value)
    return Row(key, json.dumps(value, sort_keys=True), topic)


def attach(table, stream, plan):
    table.execute_sql("""CREATE TEMPORARY TABLE result_topic (
      k STRING, v STRING, dest STRING METADATA FROM 'topic'
    ) WITH ('connector'='kafka','topic'='station_demand;station_demand_top5;bike_alerts;bike_errors',
      'properties.bootstrap.servers'='kafka:9092','properties.acks'='all',
      'sink.delivery-guarantee'='at-least-once','key.format'='raw','key.fields'='k',
      'value.format'='raw','value.fields-include'='EXCEPT_KEY')""")
    rows = stream.map(
        lambda r: encode(r, plan),
        output_type=Types.ROW_NAMED(["k", "v", "dest"], [Types.STRING()] * 3),
    ).uid("encode-results")
    statements = table.create_statement_set()
    statements.add_insert("result_topic", table.from_data_stream(rows))
    statements.attach_as_datastream()
