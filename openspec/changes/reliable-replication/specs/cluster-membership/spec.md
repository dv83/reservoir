## MODIFIED Requirements

### Requirement: Failure detection
A node SHALL treat a peer it has not heard from within the node timeout as failed and remove it from its cluster view. Replication load SHALL NOT delay heartbeats enough to make a live peer look failed. A removed peer SHALL return to the cluster view when it is heard from again.

#### Scenario: Peer stops
- **WHEN** a peer stops sending heartbeats for longer than the node timeout
- **THEN** the remaining nodes no longer list it as healthy

#### Scenario: Peer returns
- **WHEN** a peer removed after the node timeout sends heartbeats again
- **THEN** the other nodes list it as healthy again

#### Scenario: Heavy replication
- **WHEN** a node is busy applying a large backlog of replicated writes
- **THEN** its peers keep listing it as healthy
