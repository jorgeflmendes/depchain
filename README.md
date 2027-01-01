<h1 align="center">DepChain</h1>

<p align="center">
  <strong>A permissioned Byzantine fault-tolerant blockchain in Java 21.</strong>
</p>

<p align="center">
  HotStuff-inspired consensus, threshold signatures, persistent block storage, Hyperledger Besu EVM execution, and adversarial cluster tests.
</p>

<p align="center">
  <a href="https://github.com/jorgeflmendes/depchain/actions/workflows/tests.yml"><img src="https://github.com/jorgeflmendes/depchain/actions/workflows/tests.yml/badge.svg" alt="Tests"></a>
  <a href="./LICENSE"><img src="https://img.shields.io/badge/License-MIT-1D4ED8" alt="MIT license"></a>
  <img src="https://img.shields.io/badge/Java-21-20201D" alt="Java 21">
  <img src="https://img.shields.io/badge/EVM-Hyperledger%20Besu-20201D" alt="Hyperledger Besu EVM">
</p>

<p align="center">
  <a href="#overview">Overview</a> Â·
  <a href="#architecture">Architecture</a> Â·
  <a href="#getting-started">Getting started</a> Â·
  <a href="#running-tests">Tests</a> Â·
  <a href="#limitations">Limitations</a>
</p>

## Overview

DepChain runs a configurable permissioned replica cluster that tolerates up to `f` Byzantine faults when `n >= 3f + 1`. Clients submit signed requests, replicas establish consensus on ordered blocks via a HotStuff-inspired quorum flow with threshold signatures, and deterministic execution updates EVM-backed state. Replay protection and persistence recovery are tested under both honest and deliberately Byzantine clusters.

## Key features

- HotStuff-inspired consensus and quorum-certificate validation
- Authenticated client and replica communication over Protobuf
- Threshold-signature exchange and key-material tooling
- Deterministic request processing with replay protection
- EVM execution with Hyperledger Besu and bundled Solidity contracts
- Persistent block storage and crash-recovery handling
- Honest, Byzantine, and adversarial-network integration tests
- YAML cluster configuration with startup invariant validation

## Architecture

```mermaid
flowchart LR
    CLIENT["Client shell / API"] -->|"signed request"| INGRESS["Replica ingress"]
    INGRESS --> CONSENSUS["HotStuff-inspired consensus"]
    CONSENSUS --> BLOCK["Ordered block"]
    BLOCK --> EXEC["Deterministic EVM execution"]
    EXEC --> STORE["Persistent block and state storage"]

    CONSENSUS <--> LINKS["Authenticated replica links"]
    LINKS --> QUORUM["Quorum certificates and threshold signatures"]
    QUORUM --> CONSENSUS
```

Main implementation packages:

- `client` â€” request construction, response validation, and interactive shell
- `server/consensus` â€” leader flow, quorum handling, and threshold signatures
- `shared/network` â€” fair-loss, stubborn, perfect, and authenticated links
- `server/execution` â€” EVM execution and contract integration
- `server/node` â€” replica lifecycle, block storage, and genesis materialization
- `shared/config` â€” configuration and genesis validation

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the request path, network stack, storage boundary, and adversarial test harness.

## Repository structure

```text
.
|-- config/                 # Cluster and genesis configuration
|-- src/main/contracts/     # Solidity contracts
|-- src/main/java/          # Client, replica, consensus, network, and EVM code
|-- src/main/proto/         # Protocol definitions
|-- src/test/java/          # Unit and integration tests
|-- CONTRIBUTING.md
|-- SECURITY.md
`-- pom.xml
```

## Getting started

Prerequisites: Java 21+ and Maven 3.6.3+.

```bash
git clone https://github.com/jorgeflmendes/depchain.git
cd depchain
mvn clean compile
mvn compile exec:java@populate
```

Start four replicas in separate terminals:

```bash
mvn -q exec:java@server "-Dexec.args=server1 config/config.yaml"
mvn -q exec:java@server "-Dexec.args=server2 config/config.yaml"
mvn -q exec:java@server "-Dexec.args=server3 config/config.yaml"
mvn -q exec:java@server "-Dexec.args=server4 config/config.yaml"
```

Start the client shell:

```bash
mvn -q exec:java@client "-Dexec.args=--config config/config.yaml --client-id client"
```

Representative commands include `depcoin-transfer`, `depcoin-balance`, `ist-transfer`, `ist-balance`, `contract-call`, and `my-address`.

## Running tests

```bash
mvn test
mvn verify
```

`mvn verify` runs integration scenarios covering invalid quorum certificates, equivocation, Byzantine replicas, forged responses, duplicated and reordered traffic, replay protection, and persistence failure recovery.

GitHub Actions executes `mvn -B clean verify` on pushes and pull requests.

## Limitations

- Research and teaching prototype, not a production blockchain.
- Default configuration targets local experimentation.
- Dynamic membership changes and production key management are outside the current scope.
- Hyperledger Besu may emit a platform-specific native-library warning on Windows; the warning alone does not indicate a failed run.

## Project origins

Developed for the **Highly Dependable Systems** course at Instituto Superior TÃ©cnico, University of Lisbon, to study Byzantine fault-tolerant replication, threshold cryptography, and deterministic EVM execution under adversarial network conditions.

## License

Licensed under the [MIT License](LICENSE). Security reports should follow [SECURITY.md](SECURITY.md), and contributions should follow [CONTRIBUTING.md](CONTRIBUTING.md).
