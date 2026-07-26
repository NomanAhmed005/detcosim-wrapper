#!/usr/bin/env python3
"""Generate a fixed 6-wrapper DetCoSim deterministic DaceDSX co-simulation scenario."""

import argparse
import json
from pathlib import Path
from typing import Dict, List

PAYLOAD_PROFILES = {
    "small": 1024,
    "medium": 10 * 1024,
    "large": 100 * 1024,
}

WRAPPERS = ["W0", "W1", "W2", "W3", "W4", "W5"]
COORDINATOR = "W0"
MODULES = ["W1", "W2", "W3", "W4"]
MONITOR = "W5"


def topic(scenario_id: str, stream: str, src: str, dst: str) -> str:
    return f"provision.simulation.{scenario_id}.benchmark.{stream}.{src}.{dst}"


def role_for(wrapper_id: str) -> str:
    if wrapper_id == COORDINATOR:
        return "coordinator"
    if wrapper_id == MONITOR:
        return "monitor"
    return "module"


def input_topics(scenario_id: str, wrapper_id: str) -> List[str]:
    if wrapper_id == COORDINATOR:
        result_topics = [topic(scenario_id, "result", module, COORDINATOR) for module in MODULES]
        worker_acks = [topic(scenario_id, "ack", module, COORDINATOR) for module in MODULES]
        monitor_ack = [topic(scenario_id, "ack", MONITOR, COORDINATOR)]
        return result_topics + worker_acks + monitor_ack

    if wrapper_id == MONITOR:
        measurements = [topic(scenario_id, "measurement", module, MONITOR) for module in MODULES]
        coordinator_result = [topic(scenario_id, "result", COORDINATOR, MONITOR)]
        worker_acks = [topic(scenario_id, "ack", module, MONITOR) for module in MODULES]
        return measurements + coordinator_result + worker_acks

    return [
        topic(scenario_id, "request", COORDINATOR, wrapper_id),
        topic(scenario_id, "state_update", COORDINATOR, wrapper_id),
    ]


def output_topics(scenario_id: str, wrapper_id: str) -> List[str]:
    if wrapper_id == COORDINATOR:
        requests = [topic(scenario_id, "request", COORDINATOR, module) for module in MODULES]
        updates = [topic(scenario_id, "state_update", COORDINATOR, module) for module in MODULES]
        result = [topic(scenario_id, "result", COORDINATOR, MONITOR)]
        return requests + updates + result

    if wrapper_id == MONITOR:
        return [topic(scenario_id, "ack", MONITOR, COORDINATOR)]

    return [
        topic(scenario_id, "result", wrapper_id, COORDINATOR),
        topic(scenario_id, "measurement", wrapper_id, MONITOR),
        topic(scenario_id, "ack", wrapper_id, COORDINATOR),
        topic(scenario_id, "ack", wrapper_id, MONITOR),
    ]


def expected_messages_per_step(messages_this_step: int) -> int:
    # W0 requests: 4n
    # Modules result + measurement: 8n
    # W0 state_update + monitor result: 5n
    # Modules ack to W0 + W5: 8n
    # W5 ack to W0: n
    return 26 * messages_this_step


def expected_total_messages(steps: int, base_messages: int, extra_messages: int) -> int:
    total = 0
    for step in range(steps):
        n = base_messages + (step % 3) * extra_messages
        total += expected_messages_per_step(n)
    return total


def make_block(args: argparse.Namespace, scenario_id: str, wrapper_id: str, payload_size: int) -> Dict[str, object]:
    params = {
        "wrapper_id": wrapper_id,
        "role": role_for(wrapper_id),
        "num_steps": str(args.steps),
        "base_messages": str(args.base_messages),
        "extra_messages": str(args.extra_messages),
        "payload_size_bytes": str(payload_size),
        "seed": str(args.seed),
        "coordinator_id": COORDINATOR,
        "monitor_id": MONITOR,
        "module_ids": json.dumps(MODULES),
        "input_topics": json.dumps(input_topics(scenario_id, wrapper_id)),
        "output_topics": json.dumps(output_topics(scenario_id, wrapper_id)),
        "message_schema": "AvroSchemas/DetCoSimMsg.avsc",
        "receive_timeout_sec": str(args.receive_timeout_sec),
        "protocol": "detcosim_fixed_6_request_measurement_state_result_ack",
    }

    return {
        "instanceID": wrapper_id,
        "type": "DetCoSimWrapper",
        "layer": "benchmark",
        "domain": "synthetic",
        "stepLength": 1,
        "parameters": params,
        "resources": {},
        "results": {},
        "synchronized": True,
        "isExternal": False,
        "responsibilities": [wrapper_id],
        "observers": [],
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate a DetCoSim fixed-6 deterministic DaceDSX scenario.")
    parser.add_argument("--steps", type=int, default=50, help="Simulation steps")
    parser.add_argument("--base-messages", type=int, default=50, help="Base messages per stream per step")
    parser.add_argument("--extra-messages", type=int, default=10, help="Deterministic variation: base + (step %% 3) * extra")
    parser.add_argument("--payload-profile", choices=sorted(PAYLOAD_PROFILES), default="medium")
    parser.add_argument("--payload-size", type=int, default=0, help="Override payload profile size in bytes")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--scenario-id", default="", help="Explicit scenarioID. Use a new ID for each repeated Kafka run unless you delete old topics/groups.")
    parser.add_argument("--run-tag", default="", help="Append a deterministic run tag to the auto scenarioID, e.g. r001, r002. This avoids stale Kafka topics/consumer groups while keeping the workload identical.")
    parser.add_argument("--output-dir", default="_data/scenarios/TestScenarios")
    parser.add_argument("--output", default="", help="Specific output JSON path")
    parser.add_argument("--receive-timeout-sec", type=float, default=120.0)
    return parser.parse_args()


def validate(args: argparse.Namespace) -> None:
    if args.steps < 1:
        raise ValueError("--steps must be >= 1")
    if args.base_messages < 1:
        raise ValueError("--base-messages must be >= 1")
    if args.extra_messages < 0:
        raise ValueError("--extra-messages must be >= 0")
    if args.payload_size and args.payload_size < 128:
        raise ValueError("--payload-size must be >= 128")
    if args.receive_timeout_sec <= 0:
        raise ValueError("--receive-timeout-sec must be > 0")


def main() -> None:
    args = parse_args()
    validate(args)
    payload_size = args.payload_size or PAYLOAD_PROFILES[args.payload_profile]

    if args.scenario_id:
        scenario_id = args.scenario_id
    else:
        scenario_id = (
            f"detcosim_w6_s{args.steps}_b{args.base_messages}_"
            f"e{args.extra_messages}_p{payload_size}"
        )
        if args.run_tag:
            scenario_id = f"{scenario_id}_{args.run_tag}"

    scenario = {
        "scenarioID": scenario_id,
        "domainReferences": {},
        "simulationStart": 0,
        "simulationEnd": args.steps,
        "execution": {
            "randomSeed": args.seed,
            "constraints": "",
            "priority": 0,
            "syncedParticipants": 6,
        },
        "buildingBlocks": [make_block(args, scenario_id, wrapper_id, payload_size) for wrapper_id in WRAPPERS],
        "translators": [],
        "projectors": [],
    }

    if args.output:
        output = Path(args.output)
    else:
        output = Path(args.output_dir) / f"{scenario_id}.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(scenario, indent=2) + "\n", encoding="utf-8")

    print(f"Wrote {output}")
    print(f"scenarioID: {scenario_id}")
    print(f"wrappers: 6")
    print(f"payload_size_bytes: {payload_size}")
    print(f"expected application messages: {expected_total_messages(args.steps, args.base_messages, args.extra_messages)}")


if __name__ == "__main__":
    main()
