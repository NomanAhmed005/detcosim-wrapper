# DetCoSimWrapper

DetCoSimWrapper is a deterministic workload generator developed for
reproducible performance evaluation of Kafka-compatible messaging
architectures in DaceDSX.

This repository contains the DetCoSimWrapper benchmark extension only.
DaceDSX and its base wrapper components are separate dependencies and are
not distributed as part of this repository.

## DaceDSX directory layout

The files under `_data` must be copied into the corresponding `_data`
directory of a DaceDSX installation.

- `_data/executables/DetCoSimWrapper/run.sh` provides the wrapper launcher.
- `_data/scenarios/TestScenarios/` contains example scenario definitions.

# DetCoSim deterministic DaceDSX co-simulation benchmark

This package creates a new benchmark example that is **not an energy scenario**. It only takes inspiration from PyPSA/pandapower-style co-simulation:

- one wrapper sends requests,
- other wrappers update local model state,
- measurements/results are returned,
- a coordinator sends state updates,
- acknowledgements close the feedback loop.

The benchmark uses **6 fixed wrappers**:

| Wrapper | Role | Function |
|---|---|---|
| W0 | coordinator | sends requests, aggregates results, sends state updates |
| W1 | module | receives request, updates deterministic state, sends result/measurement/ack |
| W2 | module | same as W1 |
| W3 | module | same as W1 |
| W4 | module | same as W1 |
| W5 | monitor | receives measurements/results/acks and sends final ack to W0 |

## Message types

The protocol uses these Avro message types/streams:

- `request`
- `measurement`
- `state_update`
- `result`
- `ack`

Kafka topic pattern:

```text
provision.simulation.<scenarioID>.benchmark.<stream>.<source>.<destination>
```

Example:

```text
provision.simulation.detcosim_w6_s20_b6_e2_p10240.benchmark.request.W0.W1
```

## Determinism

The workload is deterministic:

- no random module is used,
- no wall-clock timestamp is stored inside Avro messages,
- message count per step is deterministic,
- payload content is deterministic,
- output JSON files exclude runtime/wall-clock measurements.

Variable messages per step:

```text
messages_this_step = base_messages + (step % 3) * extra_messages
```

For the default generated scenario:

```text
steps = 50
base_messages = 50
extra_messages = 10
payload = 10240 bytes
wrappers = 6
```

The expected application-level Avro messages are deterministic.

Per step, total sent messages are:

```text
26 * messages_this_step
```

## Files

Place/copy these into the DaceDSX repository root:

```text
DetCoSimWrapper/detcosim_wrapper.py
DetCoSimWrapper/config.properties
AvroSchemas/DetCoSimMsg.avsc
_data/executables/DetCoSimWrapper/run.sh
generate_detcosim_scenario.py
```

## Generate a scenario

From the repository root:

```bash
python3 generate_detcosim_scenario.py \
  --steps [num of steps] \
  --base-messages [num of base messages] \
  --extra-messages [num of extra messages] \
  --payload-profile [small, medium, large] \
  --output-dir _data/scenarios/TestScenarios
```

This creates something like:

```text
_data/scenarios/TestScenarios/detcosim_w6_s50_b50_e10_p10240.json
```

## Send the scenario

From `SimService`:

```bash
cd SimService
java -jar target/SendScenarioObject.jar ../_data/scenarios/TestScenarios/detcosim_w6_s20_b6_e2_p10240.json
```

## Start wrappers manually, if needed

```bash
python3 DetCoSimWrapper/detcosim_wrapper.py detcosim_w6_s20_b6_e2_p10240 W0
python3 DetCoSimWrapper/detcosim_wrapper.py detcosim_w6_s20_b6_e2_p10240 W1
python3 DetCoSimWrapper/detcosim_wrapper.py detcosim_w6_s20_b6_e2_p10240 W2
python3 DetCoSimWrapper/detcosim_wrapper.py detcosim_w6_s20_b6_e2_p10240 W3
python3 DetCoSimWrapper/detcosim_wrapper.py detcosim_w6_s20_b6_e2_p10240 W4
python3 DetCoSimWrapper/detcosim_wrapper.py detcosim_w6_s20_b6_e2_p10240 W5
```

If your DaceDSX launcher uses `_data/executables/<type>/run.sh`, the scenario type is:

```text
DetCoSimWrapper
```

## Output

Each wrapper writes a deterministic JSON file:

```text
_data/results/detcosim_results_<scenarioID>_<instanceID>.json
```

These files contain:

- total sent messages,
- total received messages,
- final deterministic state,
- per-step deterministic sent/received/state summary.

They intentionally do **not** include runtime values. Use terminal `time`, Docker stats, broker logs, or your monitoring scripts separately for runtime/CPU/memory measurements.
