#!/usr/bin/env python3
"""
DetCoSim: deterministic DaceDSX co-simulation benchmark wrapper.

Purpose
-------
This is a small synthetic co-simulation workload inspired by 
energy/PyPSA/pandapower model wrappers:
  - scenario is received from provision.simulation.<scenarioID>.scenario
  - config.properties is used for Kafka broker and Schema Registry
  - KafkaProducer uses Avro + Schema Registry
  - TimeSync controls synchronized simulation steps
  - messages are typed: request, measurement, state_update, result, ack
  - one wrapper's output changes another wrapper's deterministic state

The workload is deterministic by construction:
  - no random module
  - no wall-clock timestamp inside Avro messages
  - fixed 6-wrapper communication protocol
  - deterministic payload bytes and checksums
  - result JSON excludes runtime and wall-clock values
"""

import configparser
import json
import os
import sys
import time
from collections import defaultdict, deque
from pathlib import Path
from typing import Any, Deque, Dict, Iterable, List, Optional, Tuple

THIS_DIRECTORY = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.abspath(os.path.join(THIS_DIRECTORY, ".."))

sys.path.append(os.path.join(REPO_ROOT, "PythonBaseWrapper", "src", "logic"))
sys.path.append(os.path.join(REPO_ROOT, "PythonBaseWrapper", "src", "communication"))

from TimeSync import TimeSync  # noqa: E402
from KafkaConsumer import KafkaConsumer  # noqa: E402
from KafkaProducer import KafkaProducer  # noqa: E402

CONFIG_PATH = os.path.join(THIS_DIRECTORY, "config.properties")
SCHEMA_PATH = os.path.join(REPO_ROOT, "AvroSchemas", "DetCoSimMsg.avsc")
RESULT_DIR = os.path.join(REPO_ROOT, "_data", "results")

MOD = 2_147_483_647
STREAMS = {"request", "measurement", "state_update", "result", "ack"}


def read_config() -> Tuple[str, str]:
    config = configparser.ConfigParser()
    read_files = config.read(CONFIG_PATH)
    if not read_files:
        raise FileNotFoundError(
            f"Could not read {CONFIG_PATH}. Place config.properties next to detcosim_wrapper.py."
        )
    if "general" not in config:
        raise KeyError(f"{CONFIG_PATH} must contain a [general] section.")
    general = config["general"]
    for key in ("kafkaBroker", "schemaRegistry"):
        if key not in general or not general[key].strip():
            raise KeyError(f"Missing required config value [general] {key} in {CONFIG_PATH}.")
    return general["kafkaBroker"].strip(), general["schemaRegistry"].strip()


BROKER, REGISTRY = read_config()


class DetCoSimWrapper:
    def __init__(self, scenarioID: str, instanceID: str):
        self.scenarioID = scenarioID
        self.instanceID = instanceID
        self.kid = f"{scenarioID}.{instanceID}"

        self.topic_prefix = f"provision.simulation.{scenarioID}.benchmark."
        self.scenario_topic = [f"provision.simulation.{scenarioID}.scenario"]
        self.time_topic = f"orchestration.simulation.{scenarioID}.sync"
        self.status_topic = f"orchestration.simulation.{scenarioID}.status"

        if not os.path.exists(SCHEMA_PATH):
            raise FileNotFoundError(
                f"Missing Avro schema: {SCHEMA_PATH}. Copy DetCoSimMsg.avsc into AvroSchemas/."
            )

        self.producer = KafkaProducer(BROKER, REGISTRY, self.kid, useAvro=True, schemaPath=SCHEMA_PATH)
        self.status_producer = KafkaProducer(BROKER, REGISTRY, self.kid + ".status", useAvro=False)

        self.sce: Dict[str, Any] = {}
        self.sim: Dict[str, Any] = {}
        self.parameters: Dict[str, str] = {}
        self.timeSync: Optional[TimeSync] = None
        self.consumer: Optional[KafkaConsumer] = None

        self.role = ""
        self.num_steps = 0
        self.base_messages = 0
        self.extra_messages = 0
        self.payload_size_bytes = 0
        self.seed = 0
        self.receive_timeout_sec = 120.0
        self.coordinator_id = "W0"
        self.monitor_id = "W5"
        self.module_ids: List[str] = []
        self.input_topics: List[str] = []
        self.output_topics: List[str] = []

        self.local_state = self.initial_state(instanceID, 0)
        self.total_sent = 0
        self.total_received = 0
        self.per_step: List[Dict[str, int]] = []
        self.backlog: Dict[Tuple[int, str], Deque[Dict[str, Any]]] = defaultdict(deque)

    def log(self, message: str, to_status: bool = False) -> None:
        line = f"[{self.instanceID}] {message}"
        print(line, flush=True)
        if to_status:
            try:
                self.status_producer.produce(self.status_topic, line)
            except Exception as exc:
                print(f"[{self.instanceID}] status publish failed: {exc}", flush=True)

    def topic(self, stream: str, src: str, dst: str) -> str:
        if stream not in STREAMS:
            raise ValueError(f"Unknown stream: {stream}")
        return f"{self.topic_prefix}{stream}.{src}.{dst}"

    def required(self, key: str) -> str:
        value = self.parameters.get(key, "")
        if str(value).strip() == "":
            raise ValueError(f"Missing required parameter {key!r} for {self.instanceID}")
        return str(value).strip()

    def int_param(self, key: str, minimum: Optional[int] = None) -> int:
        value = int(self.required(key))
        if minimum is not None and value < minimum:
            raise ValueError(f"Parameter {key!r} must be >= {minimum}, got {value}")
        return value

    def json_list(self, key: str) -> List[str]:
        value = json.loads(self.required(key))
        if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
            raise ValueError(f"Parameter {key!r} must be a JSON list of strings")
        return value

    def wait_for_scenario(self) -> None:
        self.log("waiting for scenario", to_status=True)
        consumer = KafkaConsumer(BROKER, REGISTRY, self.scenario_topic, self.kid + ".scenario")
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            try:
                if msg.error():
                    continue
            except AttributeError:
                pass
            self.sce = msg.value()
            for block in self.sce.get("buildingBlocks", []):
                if block.get("instanceID") == self.instanceID:
                    self.sim = block
                    self.parameters = block.get("parameters", {})
                    break
            if self.sim:
                break
        consumer.stop()
        self.log("scenario received")

    def parse_parameters(self) -> None:
        wrapper_id = self.required("wrapper_id")
        if wrapper_id != self.instanceID:
            raise ValueError(f"wrapper_id={wrapper_id!r} must match instanceID={self.instanceID!r}")

        self.role = self.required("role")
        self.num_steps = self.int_param("num_steps", minimum=1)
        self.base_messages = self.int_param("base_messages", minimum=1)
        self.extra_messages = self.int_param("extra_messages", minimum=0)
        self.payload_size_bytes = self.int_param("payload_size_bytes", minimum=128)
        self.seed = self.int_param("seed")
        self.coordinator_id = self.required("coordinator_id")
        self.monitor_id = self.required("monitor_id")
        self.module_ids = self.json_list("module_ids")
        self.input_topics = self.json_list("input_topics")
        self.output_topics = self.json_list("output_topics")

        if "receive_timeout_sec" in self.parameters:
            self.receive_timeout_sec = float(self.parameters["receive_timeout_sec"])

        if self.role not in {"coordinator", "module", "monitor"}:
            raise ValueError(f"Unsupported role {self.role!r}")
        if len(self.module_ids) != 4:
            raise ValueError("This benchmark expects exactly 4 module wrappers plus W0 and W5")

        self.local_state = self.initial_state(self.instanceID, self.seed)
        self.log(
            f"configured role={self.role}, steps={self.num_steps}, "
            f"base_messages={self.base_messages}, extra_messages={self.extra_messages}, "
            f"payload={self.payload_size_bytes}, inputs={len(self.input_topics)}, outputs={len(self.output_topics)}",
            to_status=True,
        )

    def prepare(self) -> None:
        self.wait_for_scenario()
        self.parse_parameters()

        all_topics = sorted(set(self.input_topics + self.output_topics))
        if all_topics:
            self.producer.create_topics(all_topics)

        self.timeSync = TimeSync(
            BROKER,
            REGISTRY,
            self.time_topic,
            self.kid + ".time",
            self.sce["execution"]["syncedParticipants"],
            logging=False,
        )

        # Register input topics.
        # TimeSync announces sent-message counts on the NEXT timeAdvance(), while
        # collect_topic()/collect_many() consume and notify actual receive counts
        # during the current step. This keeps DaceDSX's sync semantics intact.
        for topic in self.input_topics:
            self.timeSync.addExpectedTopic(topic)

        self.log("joining TimeSync", to_status=True)
        self.timeSync.joinTiming()
        self.log("joined TimeSync", to_status=True)

        if self.input_topics:
            self.consumer = KafkaConsumer(BROKER, REGISTRY, self.input_topics, self.kid + ".consumer")

        self.log("prepared", to_status=True)

    @staticmethod
    def initial_state(wrapper_id: str, seed: int) -> int:
        return (seed * 97 + sum((idx + 1) * ord(ch) for idx, ch in enumerate(wrapper_id))) % MOD

    def messages_this_step(self, step: int) -> int:
        return self.base_messages + (step % 3) * self.extra_messages

    def deterministic_time_ms(self, step: int, phase: int, message_index: int) -> int:
        return step * 10_000 + phase * 1_000 + message_index

    def checksum(self, *values: int) -> int:
        value = 17 + self.seed
        for item in values:
            value = (value * 1_315_423_911 + int(item) + 2_654_435_761) % MOD
        return value

    def aggregate(self, messages: Iterable[Dict[str, Any]], salt: int) -> int:
        value = self.checksum(self.local_state, salt)
        for msg in sorted(
            messages,
            key=lambda m: (str(m["source"]), str(m["destination"]), str(m["kind"]), int(m["message_index"])),
        ):
            value = self.checksum(value, int(msg["output_checksum"]), int(msg["message_index"]), int(msg["phase"]))
        return value

    def compute_output(self, input_checksum: int, step: int, message_index: int, phase: int) -> int:
        return self.checksum(
            input_checksum,
            self.local_state,
            step + 1,
            message_index + 1,
            phase + 1,
            self.payload_size_bytes,
        )

    def payload(self, checksum: int, kind: str, step: int, message_index: int) -> str:
        prefix = f"{self.instanceID}|{kind}|s{step}|m{message_index}|c{checksum}|"
        if len(prefix) >= self.payload_size_bytes:
            return prefix[: self.payload_size_bytes]
        pattern = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
        fill_len = self.payload_size_bytes - len(prefix)
        filler = (pattern * ((fill_len // len(pattern)) + 1))[:fill_len]
        return prefix + filler

    def make_message(
        self,
        stream: str,
        kind: str,
        destination: str,
        step: int,
        message_index: int,
        phase: int,
        input_checksum: int,
        aggregate_checksum: int = 0,
    ) -> Dict[str, Any]:
        output_checksum = self.compute_output(input_checksum, step, message_index, phase)
        return {
            "scenario_id": self.scenarioID,
            "wrapper_id": self.instanceID,
            "source": self.instanceID,
            "destination": destination,
            "stream": stream,
            "kind": kind,
            "phase": phase,
            "step": step,
            "message_index": message_index,
            "messages_this_step": self.messages_this_step(step),
            "input_checksum": input_checksum,
            "output_checksum": output_checksum,
            "local_state": self.local_state,
            "aggregate_checksum": aggregate_checksum,
            "payload_size_bytes": self.payload_size_bytes,
            "seed": self.seed,
            "deterministic_time_ms": self.deterministic_time_ms(step, phase, message_index),
            "payload": self.payload(output_checksum, kind, step, message_index),
        }

    def publish(
        self,
        stream: str,
        kind: str,
        dst: str,
        step: int,
        idx: int,
        phase: int,
        input_checksum: int,
        aggregate_checksum: int = 0,
    ) -> None:
        if self.timeSync is None:
            raise RuntimeError(f"{self.instanceID} has not joined TimeSync")

        topic = self.topic(stream, self.instanceID, dst)
        value = self.make_message(stream, kind, dst, step, idx, phase, input_checksum, aggregate_checksum)
        self.producer.produce(
            topic,
            value,
            key=f"{self.instanceID}-{dst}",
            timestamp=self.timeSync.currentLocalTime,
        )
        self.timeSync.notifiyAboutSentMessage(topic)
        self.total_sent += 1

    def poll_until_buffered(self, step: int) -> None:
        if self.consumer is None:
            raise RuntimeError(f"{self.instanceID} has no consumer")

        deadline = time.time() + self.receive_timeout_sec
        while time.time() < deadline:
            msg = self.consumer.poll(0.5)
            if msg is None:
                continue
            try:
                if msg.error():
                    continue
            except AttributeError:
                pass
            topic = msg.topic()
            value = msg.value()
            if not isinstance(value, dict):
                self.log(f"ignored non-dict message on {topic}: {value!r}")
                continue
            try:
                msg_step = int(value["step"])
            except Exception:
                self.log(f"ignored message without valid step on {topic}: {value!r}")
                continue
            if msg_step < step:
                self.log(f"ignored stale step {msg_step} message on {topic}; current step is {step}")
                continue
            self.backlog[(msg_step, topic)].append(value)
            return

        raise TimeoutError(
            f"{self.instanceID} timed out after {self.receive_timeout_sec}s waiting for step {step}. "
            f"Input topics: {self.input_topics}"
        )

    def collect_topic(self, topic: str, step: int, count: int) -> List[Dict[str, Any]]:
        values: List[Dict[str, Any]] = []
        key = (step, topic)
        while len(values) < count:
            while not self.backlog[key]:
                self.poll_until_buffered(step)
            value = self.backlog[key].popleft()
            if int(value["step"]) != step:
                continue
            values.append(value)
            self.timeSync.notifiyAboutReceivedMessage(topic)
            self.total_received += 1
        values.sort(key=lambda msg: int(msg["message_index"]))
        return values

    def collect_many(self, topics: List[str], step: int, count: int) -> List[Dict[str, Any]]:
        result: List[Dict[str, Any]] = []
        for topic in topics:
            result.extend(self.collect_topic(topic, step, count))
        return result

    def coordinator_step(self, step: int) -> None:
        n = self.messages_this_step(step)

        # Phase 1: coordinator requests deterministic work from all modules.
        for module in self.module_ids:
            for idx in range(n):
                self.publish("request", "request", module, step, idx, phase=1, input_checksum=self.local_state)

        # Phase 2: collect module results.
        result_topics = [self.topic("result", module, self.instanceID) for module in self.module_ids]
        results = self.collect_many(result_topics, step, n)
        aggregate = self.aggregate(results, salt=201 + step)
        self.local_state = self.checksum(self.local_state, aggregate, step, 2)

        # Phase 3: send updated state to modules and a summary result to monitor.
        for module in self.module_ids:
            for idx in range(n):
                self.publish("state_update", "state_update", module, step, idx, phase=3, input_checksum=aggregate, aggregate_checksum=aggregate)
        for idx in range(n):
            self.publish("result", "result", self.monitor_id, step, idx, phase=3, input_checksum=aggregate, aggregate_checksum=aggregate)

        # Phase 4: collect acknowledgements from modules and monitor.
        ack_topics = [self.topic("ack", module, self.instanceID) for module in self.module_ids]
        ack_topics.append(self.topic("ack", self.monitor_id, self.instanceID))
        acks = self.collect_many(ack_topics, step, n)
        ack_aggregate = self.aggregate(acks, salt=401 + step)
        self.local_state = self.checksum(self.local_state, ack_aggregate, step, 4)

    def module_step(self, step: int) -> None:
        n = self.messages_this_step(step)

        # Phase 1: receive coordinator requests.
        request_topic = self.topic("request", self.coordinator_id, self.instanceID)
        requests = self.collect_topic(request_topic, step, n)
        request_aggregate = self.aggregate(requests, salt=101 + step)
        self.local_state = self.checksum(self.local_state, request_aggregate, step, 1)

        # Phase 2: publish local result to coordinator and measurement to monitor.
        for msg in requests:
            idx = int(msg["message_index"])
            input_checksum = int(msg["output_checksum"])
            self.publish("result", "result", self.coordinator_id, step, idx, phase=2, input_checksum=input_checksum, aggregate_checksum=request_aggregate)
            self.publish("measurement", "measurement", self.monitor_id, step, idx, phase=2, input_checksum=input_checksum, aggregate_checksum=request_aggregate)

        # Phase 3: receive coordinator state updates.
        update_topic = self.topic("state_update", self.coordinator_id, self.instanceID)
        updates = self.collect_topic(update_topic, step, n)
        update_aggregate = self.aggregate(updates, salt=301 + step)
        self.local_state = self.checksum(self.local_state, update_aggregate, step, 3)

        # Phase 4: acknowledge the update to coordinator and monitor.
        for msg in updates:
            idx = int(msg["message_index"])
            input_checksum = int(msg["output_checksum"])
            self.publish("ack", "ack", self.coordinator_id, step, idx, phase=4, input_checksum=input_checksum, aggregate_checksum=update_aggregate)
            self.publish("ack", "ack", self.monitor_id, step, idx, phase=4, input_checksum=input_checksum, aggregate_checksum=update_aggregate)

    def monitor_step(self, step: int) -> None:
        n = self.messages_this_step(step)

        # Phase 2: collect measurements from modules.
        measurement_topics = [self.topic("measurement", module, self.instanceID) for module in self.module_ids]
        measurements = self.collect_many(measurement_topics, step, n)

        # Phase 3: collect coordinator summary result.
        result_topic = self.topic("result", self.coordinator_id, self.instanceID)
        coordinator_results = self.collect_topic(result_topic, step, n)

        # Phase 4: collect module acknowledgements and respond to coordinator.
        module_ack_topics = [self.topic("ack", module, self.instanceID) for module in self.module_ids]
        module_acks = self.collect_many(module_ack_topics, step, n)
        aggregate = self.aggregate(measurements + coordinator_results + module_acks, salt=501 + step)
        self.local_state = self.checksum(self.local_state, aggregate, step, 5)

        for idx in range(n):
            self.publish("ack", "ack", self.coordinator_id, step, idx, phase=5, input_checksum=aggregate, aggregate_checksum=aggregate)

    def run_step(self, step: int) -> None:
        before_sent = self.total_sent
        before_received = self.total_received
        before_state = self.local_state

        if self.role == "coordinator":
            self.coordinator_step(step)
        elif self.role == "module":
            self.module_step(step)
        elif self.role == "monitor":
            self.monitor_step(step)
        else:
            raise ValueError(f"Unsupported role {self.role!r}")

        self.per_step.append(
            {
                "step": step,
                "messages_this_step": self.messages_this_step(step),
                "state_before": before_state,
                "state_after": self.local_state,
                "sent": self.total_sent - before_sent,
                "received": self.total_received - before_received,
            }
        )

    def write_results(self) -> None:
        Path(RESULT_DIR).mkdir(parents=True, exist_ok=True)
        result = {
            "scenarioID": self.scenarioID,
            "instanceID": self.instanceID,
            "role": self.role,
            "seed": self.seed,
            "num_steps": self.num_steps,
            "base_messages": self.base_messages,
            "extra_messages": self.extra_messages,
            "payload_size_bytes": self.payload_size_bytes,
            "total_sent": self.total_sent,
            "total_received": self.total_received,
            "final_state": self.local_state,
            "per_step": self.per_step,
        }
        output = os.path.join(RESULT_DIR, f"detcosim_results_{self.scenarioID}_{self.instanceID}.json")
        with open(output, "w", encoding="utf-8") as f:
            json.dump(result, f, indent=2, sort_keys=True)
            f.write("\n")
        self.log(f"wrote deterministic result file: {output}", to_status=True)

    def run(self) -> None:
        # SendScenarioObject uses two plain status keywords:
        #   - "simulating" marks the start time used for rough duration output.
        #   - "finished" tells the status listener to stop.
        # Only the coordinator publishes these lifecycle keywords. Publishing
        # them from every wrapper can stop the listener before all result files
        # are written.
        if self.instanceID == self.coordinator_id:
            self.log("simulating", to_status=True)
        else:
            self.log("simulation start")

        try:
            for step in range(self.num_steps):
                self.log(f"step {step + 1}/{self.num_steps} start")
                if self.timeSync is None:
                    raise RuntimeError(f"{self.instanceID} has not joined TimeSync")
                self.timeSync.timeAdvance(int(self.sim.get("stepLength", 1)))
                self.run_step(step)
                self.log(
                    f"step {step + 1}/{self.num_steps} end; "
                    f"sent={self.total_sent}, received={self.total_received}, state={self.local_state}"
                )

            # Final advance announces messages produced in the last step and lets
            # receivers satisfy TimeSync's announced receive counts.
            if self.timeSync is None:
                raise RuntimeError(f"{self.instanceID} has not joined TimeSync")
            self.timeSync.timeAdvance(int(self.sim.get("stepLength", 1)))
            self.write_results()
            self.log(
                f"simulation end; sent={self.total_sent}, "
                f"received={self.total_received}, final_state={self.local_state}",
                to_status=self.instanceID == self.coordinator_id,
            )

            if self.instanceID == self.coordinator_id:
                self.log("finished", to_status=True)
        finally:
            if self.consumer is not None:
                self.consumer.stop()
            if self.timeSync is not None:
                self.timeSync.leaveTiming()


def main() -> None:
    if len(sys.argv) > 2:
        scenarioID, instanceID = sys.argv[1], sys.argv[2]
    else:
        print("Usage: python3 detcosim_wrapper.py <scenarioID> <instanceID>", flush=True)
        sys.exit(1)

    wrapper = None
    try:
        wrapper = DetCoSimWrapper(scenarioID, instanceID)
        wrapper.prepare()
        wrapper.run()
    except KeyboardInterrupt:
        print("\nCancelled by user. Bye!", flush=True)
    except Exception as exc:
        print(f"Fatal error in DetCoSimWrapper: {exc}", flush=True)
        if wrapper is not None:
            try:
                wrapper.log(f"fatal error: {exc}", to_status=True)
            except Exception:
                pass
        raise


if __name__ == "__main__":
    main()
