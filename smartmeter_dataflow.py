# Alexy Pichette 100822470
# Milestone 3
# feb 11, 2026

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
import json

PROJECT = "pubsub-ms1"
INPUT_TOPIC = "projects/pubsub-ms1/topics/smartmeter-raw"
OUTPUT_TOPIC = "projects/pubsub-ms1/topics/smartmeter-processed"

class ParseJson(beam.DoFn):
    def process(self, element):
        try:
            data = json.loads(element.decode("utf-8"))
            yield data
        except:
            pass

class FilterMissing(beam.DoFn):
    def process(self, element):
        if (
            element.get("time") in [None, ""] or
            element.get("profileName") in [None, ""] or
            element.get("temperature") in [None, ""] or
            element.get("humidity") in [None, ""] or
            element.get("pressure") in [None, ""]
        ):
            return
        yield element

class ConvertUnits(beam.DoFn):
    def process(self, element):
        try:
            temp_c = float(element["temperature"])
            pressure_kpa = float(element["pressure"])

            temp_f = temp_c * 1.8 + 32
            pressure_psi = pressure_kpa / 6.895

            element["temperature"] = temp_f
            element["pressure"] = pressure_psi

            yield element
        except:
            pass

def run():
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as p:
        (
            p
            | "Read from PubSub" >> beam.io.ReadFromPubSub(topic=INPUT_TOPIC)
            | "Parse JSON" >> beam.ParDo(ParseJson())
            | "Filter Missing" >> beam.ParDo(FilterMissing())
            | "Convert Units" >> beam.ParDo(ConvertUnits())
            | "To JSON String" >> beam.Map(lambda x: json.dumps(x).encode("utf-8"))
            | "Write to PubSub" >> beam.io.WriteToPubSub(OUTPUT_TOPIC)
        )

if __name__ == "__main__":
    run()
