## ADDED Requirements

### Requirement: Replication under load
Between connected nodes, replication SHALL NOT silently lose events when writes arrive faster than a peer applies them. The writing node SHALL slow its writers to the rate its peers sustain. A peer that makes no progress SHALL NOT hold up writers for more than a few seconds; it is then treated as lagging.

#### Scenario: Burst larger than every queue
- **WHEN** a client writes several hundred thousand entries to one node as fast as it can
- **THEN** the other nodes hold all of them within seconds of the last write, without waiting for periodic anti-entropy

#### Scenario: Peer stops reading
- **WHEN** a peer accepts connections but stops processing replication
- **THEN** writes on the other nodes stall for at most a few seconds and then continue

### Requirement: Catching up after a gap
A node that missed replication events because it was lagging, its connection broke, or it has just joined SHALL promptly be sent the full state of every shard, reconciled under the same conflict rules.

#### Scenario: Lagging peer recovers
- **WHEN** a peer that was treated as lagging processes replication again
- **THEN** it converges to the same state as the others without waiting for periodic anti-entropy

#### Scenario: Connection breaks during writes
- **WHEN** the connection between two nodes breaks while writes are being replicated and is then re-established
- **THEN** both nodes converge to the same state

#### Scenario: New node joins
- **WHEN** a node joins a cluster that already holds data
- **THEN** it receives that data right away
